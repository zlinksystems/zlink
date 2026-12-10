export interface ZLinkPostgresqlLocationOptions {
  readonly connectionString: string;
  readonly schema?: string;
  readonly namespace: string;
  readonly operationTimeoutMs?: number;
}
