package systems.zlink.framework.perf;

import org.jspecify.annotations.Nullable;

public record PerfDriveReply(boolean started, @Nullable PerfEchoReply echo) {}
