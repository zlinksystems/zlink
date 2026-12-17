package perfcommon

import (
	"errors"
	"fmt"
	"time"

	zlink "zlink.systems/zlink"
)

// WaitReady observes one absolute deadline, including all requested
// events. Single routed sockets progress alongside their own monitors.
func WaitReady(monitor *zlink.SocketMonitor, activity zlink.SocketTarget, count int, deadline time.Time) error {
	poller, err := zlink.NewPoller()
	if err != nil {
		return err
	}
	defer poller.Close()
	if err := poller.AddMonitor(monitor, zlink.PollIn, 0); err != nil {
		return err
	}
	if activity != nil {
		if err := poller.AddSocket(activity, zlink.PollIn, 1); err != nil {
			return err
		}
	}
	var events [1]zlink.PollEvent
	for time.Until(deadline) > 0 {
		event, err := WaitPollerOne(poller, events[:], max(time.Millisecond, time.Until(deadline)))
		if err != nil {
			if IsTransient(err) {
				continue
			}
			return err
		}
		if event == nil || event.Slot != 0 {
			continue
		}
		info, err := monitor.Recv(zlink.RecvFlagsDontWait)
		if err != nil && !isNoData(err) {
			return err
		}
		if info == nil {
			continue
		}
		if !info.IsConnectionReady() {
			return fmt.Errorf("connection failed: monitor event %v, value %d", info.Event, info.Value)
		}
		count--
		if count == 0 {
			return nil
		}
	}
	return fmt.Errorf("connection did not become ready")
}

func isNoData(err error) bool {
	var recvErr *zlink.RecvError
	return errors.As(err, &recvErr) && recvErr.Result == zlink.RecvNoData
}
