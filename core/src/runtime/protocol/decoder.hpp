/* SPDX-License-Identifier: MPL-2.0 */

#ifndef __ZLINK_DECODER_HPP_INCLUDED__
#define __ZLINK_DECODER_HPP_INCLUDED__

#include <algorithm>
#include <cstddef>
#include <cstring>

#include "core/options.hpp"
#include "protocol/decoder_allocators.hpp"
#include "utils/err.hpp"
#include "protocol/i_decoder.hpp"
#include "utils/stdint.hpp"

namespace zlink
{
//  Helper base class for decoders that know the amount of data to read
//  in advance at any moment. Knowing the amount in advance is a property
//  of the protocol used. 0MQ framing protocol is based size-prefixed
//  paradigm, which qualifies it to be parsed by this class.
//  On the other hand, XML-based transports (like XMPP or SOAP) don't allow
//  for knowing the size of data to read in advance and should use different
//  decoding algorithms.
//
//  This class implements the state machine that parses the incoming buffer.
//  Derived class should implement individual state machine actions.
//
//  Buffer management is done by an allocator policy.
template <typename T, typename A> class decoder_base_t : public i_decoder
{
  public:
    //  max_read_size_ is the largest buffer get_buffer hands out.
    explicit decoder_base_t (const size_t max_read_size_) :
        _next (NULL),
        _read_pos (NULL),
        _to_read (0),
        _allocator (max_read_size_),
        _read_filled_buffer (false),
        _read_met_large_body (false),
        _buffer_read_size (0),
        _input_end (NULL),
        _undecoded (0)
    {
        _buf = _allocator.allocate ();
    }

    ~decoder_base_t () ZLINK_OVERRIDE { _allocator.deallocate (); }

    //  Returns a buffer to be filled with binary data.
    void get_buffer (unsigned char **data_, std::size_t *size_) ZLINK_FINAL
    {
        //  A size change replaces the block, so it waits until no input is left.
        if (_undecoded == 0)
            _allocator.set_allocation_size (next_read_size ());

        //  If we are expected to read large message, we'll opt for zero-
        //  copy, i.e. we'll ask caller to fill the data directly to the
        //  message. Note that subsequent read(s) are non-blocking, thus
        //  each single read reads at most SO_RCVBUF bytes at once not
        //  depending on how large is the chunk returned from here.
        //  As a consequence, large messages being received won't block
        //  other engines running in the same I/O thread for excessive
        //  amounts of time.
        if (_to_read >= _allocator.size ()) {
            *data_ = _read_pos;
            *size_ = _to_read;
            return;
        }

        //  The buffer starts at the input still to decode, or at the end of
        //  the last read: no message points past either.
        _buf = _allocator.allocate_after (_input_end - _undecoded, continued_read_size ());
        *data_ = _buf;
        *size_ = static_cast<std::size_t> (_allocator.data () + _allocator.size () - _buf);
    }

    //  Processes the data in the buffer previously allocated using
    //  get_buffer function. size_ argument specifies number of bytes
    //  actually filled into the buffer. Function returns 1 when the
    //  whole message was decoded or 0 when more data is required.
    //  On error, -1 is returned and errno set accordingly.
    //  Number of bytes processed is returned in bytes_used_.
    int decode (const unsigned char *data_, std::size_t size_, std::size_t &bytes_used_) ZLINK_FINAL
    {
        bytes_used_ = 0;
        _undecoded = size_;
        _input_end = data_ + size_;

        //  Input at the start of the buffer is a new buffer read.
        if (data_ == _buf) {
            _read_filled_buffer = size_ >= _allocator.allocation_size ();
            _read_met_large_body = false;
            _buffer_read_size = size_;
        }

        // The allocator can expose the decoder's destination directly for a
        // zero-copy transport read. In that ownership mode no copy-loop state
        // remains to perform: advance the destination once, then run framing
        // actions until another read is required. Derived actions still own
        // frame admission and can return EAGAIN exactly as in the generic path.
        if (data_ == _read_pos && size_ <= _to_read) {
            _read_pos += size_;
            _to_read -= size_;
            bytes_used_ = size_;
            _undecoded = 0;

            while (_to_read == 0) {
                const int rc =
                  (static_cast<T *> (this)->*_next) (data_ + bytes_used_);
                if (rc != 0)
                    return rc;
            }
            return 0;
        }

        while (bytes_used_ < size_) {
            //  Copy the data from buffer to the message.
            const size_t to_copy = std::min (_to_read, size_ - bytes_used_);
            // Only copy when destination address is different from the
            // current address in the buffer.
            if (_read_pos != data_ + bytes_used_) {
                memcpy (_read_pos, data_ + bytes_used_, to_copy);
            }

            _read_pos += to_copy;
            _to_read -= to_copy;
            bytes_used_ += to_copy;
            _undecoded -= to_copy;
            //  Try to get more space in the message to fill in.
            //  If none is available, return.
            while (_to_read == 0) {
                // pass current address in the buffer
                const int rc = (static_cast<T *> (this)->*_next) (data_ + bytes_used_);
                if (rc != 0)
                    return rc;
            }
        }

        return 0;
    }

    void resize_buffer (std::size_t new_size_) ZLINK_FINAL { _allocator.resize (new_size_); }

  protected:
    //  Prototype of state machine action. Action should return false if
    //  it is unable to push the data to the system.
    typedef int (T::*step_t) (unsigned char const *);

    //  This function should be called from derived class to read data
    //  from the buffer and schedule next state machine action.
    void next_step (void *read_pos_, std::size_t to_read_, step_t next_)
    {
        _read_pos = static_cast<unsigned char *> (read_pos_);
        _to_read = to_read_;
        _next = next_;
        if (is_large_body (to_read_))
            _read_met_large_body = true;
    }

    A &get_allocator () { return _allocator; }

    std::size_t bytes_left_in_step () const { return _to_read; }

  private:
    std::size_t base_read_size () const
    {
        return std::min (_allocator.max_size (),
                         static_cast<std::size_t> (default_read_batch_size));
    }

    //  Reading less into the buffer leaves the rest of a large body to a direct
    //  read. A body its block could keep is still copied when it crosses the end
    //  of the block, so the limit is below half the block; a quarter is measured.
    bool is_large_body (std::size_t size_) const { return size_ >= _allocator.max_size () / 4; }

    //  The size of the next buffer read follows what the last one contained.
    std::size_t next_read_size () const
    {
        if (_read_met_large_body)
            return base_read_size ();
        if (_read_filled_buffer)
            return _allocator.max_size ();
        return _allocator.allocation_size ();
    }

    //  What the rest of a block messages hold must exceed for the next read to
    //  go there: the input still to decode, which stays in place, and as much
    //  as the last buffer read held. A shorter rest cuts that read short, and a
    //  frame that crosses the end of the block is copied.
    std::size_t continued_read_size () const { return _undecoded + _buffer_read_size; }

    //  Next step. If set to NULL, it means that associated data stream
    //  is dead. Note that there can be still data in the process in such
    //  case.
    step_t _next;

    //  Where to store the read data.
    unsigned char *_read_pos;

    //  How much data to read before taking next step.
    std::size_t _to_read;

    //  The duffer for data to decode.
    A _allocator;
    unsigned char *_buf;

    //  What the last buffer read contained. Direct reads leave both alone.
    bool _read_filled_buffer;
    bool _read_met_large_body;
    std::size_t _buffer_read_size;

    //  End of the input passed to the last decode call, and how much of that
    //  input the call has not consumed.
    const unsigned char *_input_end;
    std::size_t _undecoded;

    ZLINK_NON_COPYABLE_NOR_MOVABLE (decoder_base_t)
};
}

#endif
