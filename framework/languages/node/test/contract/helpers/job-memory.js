/**
 * Adds one waiting job that alone reaches the largest job memory limit, so no
 * source gets a new permit until the job is released.
 */
function holdJobMemory(queue) {
  const job = queue.takeResident('local');
  job.markApplicationQueued(512 * 1024 * 1024);
  return job;
}

module.exports = { holdJobMemory };
