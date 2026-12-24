'use strict';

//  Tests that repeat one case to catch a rare ordering run it once. A release run sets
//  ZLINK_TEST_FULL=1 and runs the count written in the test. Do not use this for a count
//  that a test measures or that its expected result depends on, or when all the
//  repetitions of a file take less than half a second.
function repeatCount(count) {
  return process.env.ZLINK_TEST_FULL === '1' ? count : 1;
}

module.exports = { repeatCount };
