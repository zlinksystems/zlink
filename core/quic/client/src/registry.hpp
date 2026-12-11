/* SPDX-License-Identifier: MPL-2.0 */

#pragma once

#include <cstdint>
#include <memory>
#include <mutex>
#include <vector>

namespace zlink_quic {

// Maps an opaque generation|slot handle to a shared object. A freed slot bumps its generation, so an
// old handle never reaches a later object that reuses the slot. Lookups take the lock only to copy
// the shared_ptr; the caller uses the object outside the lock.
template <typename T>
class Registry {
public:
    uint64_t Add(std::shared_ptr<T> object) {
        std::lock_guard<std::mutex> lock(mutex_);
        size_t index;
        if (!free_.empty()) {
            index = free_.back();
            free_.pop_back();
        } else {
            index = slots_.size();
            slots_.emplace_back();
        }
        Slot &slot = slots_[index];
        slot.object = std::move(object);
        return (static_cast<uint64_t>(slot.generation) << 32) | static_cast<uint64_t>(index + 1);
    }

    std::shared_ptr<T> Get(uint64_t handle) const {
        std::lock_guard<std::mutex> lock(mutex_);
        const Slot *slot = Find(handle);
        return slot ? slot->object : nullptr;
    }

    // Invalidates the handle and returns the object (null for a stale or unknown handle).
    std::shared_ptr<T> Remove(uint64_t handle) {
        std::lock_guard<std::mutex> lock(mutex_);
        Slot *slot = Find(handle);
        if (!slot) return nullptr;
        std::shared_ptr<T> object = std::move(slot->object);
        slot->object.reset();
        if (++slot->generation == 0) slot->generation = 1;
        free_.push_back(static_cast<size_t>((handle & 0xffffffffu) - 1));
        return object;
    }

private:
    struct Slot {
        std::shared_ptr<T> object;
        uint32_t generation = 1;
    };

    Slot *Find(uint64_t handle) { return const_cast<Slot *>(std::as_const(*this).Find(handle)); }
    const Slot *Find(uint64_t handle) const {
        const uint64_t slot_number = handle & 0xffffffffu;
        if (slot_number == 0 || slot_number > slots_.size()) return nullptr;
        const Slot &slot = slots_[slot_number - 1];
        if (!slot.object || slot.generation != static_cast<uint32_t>(handle >> 32)) return nullptr;
        return &slot;
    }

    mutable std::mutex mutex_;
    std::vector<Slot> slots_;
    std::vector<size_t> free_;
};

}  // namespace zlink_quic
