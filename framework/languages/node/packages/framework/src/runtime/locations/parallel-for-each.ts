export const LOCATION_STORE_WRITE_CONCURRENCY = 64;

export async function parallelForEach<T>(
  values: readonly T[],
  concurrency: number,
  operation: (value: T, index: number) => Promise<void>
): Promise<void> {
  let next = 0;
  await Promise.all(
    Array.from({ length: Math.min(concurrency, values.length) }, async () => {
      while (next < values.length) {
        const index = next++;
        await operation(values[index]!, index);
      }
    })
  );
}
