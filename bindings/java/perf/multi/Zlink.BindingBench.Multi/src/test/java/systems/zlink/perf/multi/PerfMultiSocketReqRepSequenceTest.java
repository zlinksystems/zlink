/* SPDX-License-Identifier: MPL-2.0 */
package systems.zlink.perf.multi;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;
import systems.zlink.perf.PerfUtil;

class PerfMultiSocketReqRepSequenceTest {
    @Test
    void eachRequesterKeepsItsOrdinalUntilAdmission() {
        try (var templates = new PerfMultiSocketReqRep.RequestPayloadTemplates(64, 2)) {
            templates.startPhase();
            long first = prepareAndRead(templates, 0);
            assertEquals(1, first);
            assertEquals(first, prepareAndRead(templates, 0));
            assertEquals(first, prepareAndRead(templates, 1));
            templates.accepted(0);
            assertEquals(first + 1, prepareAndRead(templates, 0));
            assertEquals(first, prepareAndRead(templates, 1));
            templates.startPhase();
            assertEquals(first, prepareAndRead(templates, 0));
        }
    }

    private static long prepareAndRead(
            PerfMultiSocketReqRep.RequestPayloadTemplates templates, int index) {
        templates.prepare(index, (byte) 1, System.nanoTime());
        try (var payload = templates.copyForSubmit(index)) {
            return PerfUtil.measurementSequence(payload);
        }
    }
}
