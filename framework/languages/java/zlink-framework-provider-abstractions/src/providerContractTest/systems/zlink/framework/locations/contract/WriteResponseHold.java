package systems.zlink.framework.locations.contract;

/** Holds a write response at the fixture transport after the server has processed the write. */
public interface WriteResponseHold extends AutoCloseable {
    default boolean isDeadlineFailure(Throwable failure) {
        return failure instanceof java.util.concurrent.TimeoutException;
    }

    void awaitHeld() throws InterruptedException;

    @Override
    void close();
}
