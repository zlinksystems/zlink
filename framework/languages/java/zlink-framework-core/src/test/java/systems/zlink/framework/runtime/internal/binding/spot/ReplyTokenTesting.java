/* SPDX-License-Identifier: Elastic-2.0 */

package systems.zlink.framework.runtime.internal.binding.spot;

/** Test factory for an opaque token that is only forwarded to a fake reply sender. */
public final class ReplyTokenTesting {
    private ReplyTokenTesting() {}

    public static ReplyToken token() {
        return new ReplyToken(new byte[] {1});
    }
}
