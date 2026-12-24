const SampleNames = {
  apiA: 'api-a',
  apiB: 'api-b',
  workflowA: 'workflow-a',
  workflowB: 'workflow-b',
  orderWorkflowSpotType: 'shoppingmall.order-workflow',
  orderWorkflowSpotMesh: 'shoppingmall.order-workflow.spot',
  clientTimeout: 30_000,
  // Longer than two workflow requests and than the 30 s deadline of a planned relocation.
  httpRequestTimeout: 45_000,
  workflowRetryDelay: 1_500,
  requestTimeout: 5_000,
  pollDelay: 50
} as const;

export { SampleNames };
