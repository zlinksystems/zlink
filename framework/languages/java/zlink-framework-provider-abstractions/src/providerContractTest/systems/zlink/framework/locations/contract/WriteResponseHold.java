package systems.zlink.framework.locations.contract;

/** Holds a write response at the fixture transport after the server has processed the write. */
public interface WriteResponseHold extends AutoCloseable {
    void awaitHeld() throws InterruptedException;

    @Override
    void close();
}
