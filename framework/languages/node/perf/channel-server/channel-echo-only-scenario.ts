import { Inject, Injectable } from '@nestjs/common';
import type {
  ZLinkClientServerRuntime,
  ZLinkMessageContext,
  ZLinkRouteClient,
  ZLinkRouteMeshRuntime,
  ZLinkSendHandler
} from '@zlink-systems/framework';
import { PerfClock } from '../shared/clock';
import {
  DecimalText,
  PerfEchoReply,
  PerfEchoRequest,
  RoleConfig,
  useComparisonSlots
} from '../shared/contracts';
import { Measurement } from '../shared/measurement';
import { PayloadPattern } from '../shared/payload';
import { ObjectsReadiness } from '../server-support/server-application';
import { runComparisonStreams, runRequestStreams, until } from '../server-support/wait';

// §11.2: two Channel processes, manual RouteMesh or ClientServer, no Store/objects.
// Source public request -> typed identity/full-byte validation is one operation.
// JSON payloads: 1024/4096, request/ordinary. Connector/Actor/Spot/worker/fanout metrics do not apply.
export class ChannelEchoOnlyScenario {
  private sequences: number[] = [];
  private comparisonRequests: PerfEchoRequest[] = [];
  private readonly comparison: boolean;

  constructor(
    private readonly client: ZLinkRouteClient,
    private readonly measurement: Measurement,
    private readonly config: RoleConfig,
    private readonly meshRuntime: ZLinkRouteMeshRuntime,
    private readonly channelRuntime: ZLinkClientServerRuntime,
    private readonly readiness: ObjectsReadiness
  ) {
    this.comparison = useComparisonSlots(config);
  }

  async prepare(): Promise<void> {
    const { config, measurement } = this;
    const timeoutMs = config.workload.setupTimeoutMs;
    try {
      let channelTargetStatus: unknown;
      // observe() is a change stream, not an initial snapshot (monitoring §6): query public status until setup evidence is ready.
      await until(
        () => {
          if (config.topology === 'routemesh') {
            const status = this.meshRuntime.snapshot(config.meshName!);
            const channel = status.channels.find((item) => item.channelName === config.channelName);
            if (status.isReady && channel?.isReady && channel.readyTargetCount > 0) {
              channelTargetStatus = channel;
              return true;
            }
            return false;
          }
          const status = this.channelRuntime.snapshot(config.channelName!);
          if (status.isReady && status.readyTargetCount > 0) {
            channelTargetStatus = status;
            return true;
          }
          return false;
        },
        timeoutMs,
        'the Channel target to be ready'
      );
      this.sequences = new Array<number>(config.workload.logicalStreams as number).fill(0);
      if (this.comparison)
        this.comparisonRequests = this.sequences.map((_, stream) => measurement.request(stream, 0));
      const request = measurement.request(0, ++this.sequences[0], true);
      if (config.mode === 'send') {
        await this.client.sendToChannel(config.channelName!, request).submit();
        measurement.setupEvidence = [
          {
            kind: 'sendAdmission',
            source: 'ZLinkRouteClient.sendToChannel.submit',
            observedValue: request.correlationId
          }
        ];
      } else {
        const reply = await this.client
          .requestToChannel(config.channelName!, request)
          .timeout(measurement.callTimeout())
          .submit<PerfEchoReply>(AbortSignal.timeout(timeoutMs));
        PayloadPattern.validateIdentity(request, reply);
        measurement.pattern.validate(reply.payload);
        measurement.setupEvidence = [
          {
            kind: 'typedProbeEcho',
            source: 'ZLinkRouteClient.requestToChannel.submit<PerfEchoReply>',
            observedValue: {
              correlationId: request.correlationId,
              receivedTicks: reply.receivedTicks,
              clockDomainId: reply.clockDomainId
            }
          }
        ];
      }
      this.readiness.set(true, '', [
        {
          kind: 'channelTarget',
          source:
            config.topology === 'routemesh'
              ? 'ZLinkRouteMeshRuntime.snapshot'
              : 'ZLinkClientServerRuntime.snapshot',
          observedValue: channelTargetStatus
        }
      ]);
    } catch (error) {
      measurement.recordDiagnostic(error);
    }
  }

  run = (): Promise<void> => {
    const { config, measurement } = this;
    const { phase, resetSeq } = measurement;
    for (const request of this.comparisonRequests) {
      request.phase = phase;
      request.resetSeq = resetSeq;
    }
    const streams = config.workload.logicalStreams as number;
    if (this.comparison) {
      const channelName = config.channelName!;
      const endTicks = measurement.endTicks;
      const isSealed = () => measurement.isSealed;
      const now = () => PerfClock.now();
      const onError = (error: unknown) => measurement.recordDiagnostic(error);
      if (config.mode === 'send') {
        return runComparisonStreams({
          kind: 'send',
          streams,
          endTicks,
          isSealed,
          now,
          onError,
          submit: (stream, issued) => {
            const sequence = ++this.sequences[stream];
            const request = this.comparisonRequests[stream];
            const started = measurement.beginOperation('send', issued);
            if (started === undefined) return undefined;
            request.sequence = DecimalText.of(sequence);
            request.correlationId = `${request.cellId}/${request.phase}/${stream}/${request.sequence}`;
            request.sentTicks = DecimalText.of(started);
            try {
              return this.client.sendToChannel(channelName, request).submit();
            } catch (error) {
              measurement.completeOperation(started, error);
              return undefined;
            }
          },
          complete: (issued, error) => {
            measurement.completeOperation(issued, error);
          }
        });
      }
      return runComparisonStreams({
        kind: 'request',
        streams,
        endTicks,
        isSealed,
        now,
        onError,
        submit: (stream, issued) => {
          const sequence = ++this.sequences[stream];
          const request = this.comparisonRequests[stream];
          const started = measurement.beginOperation('request', issued);
          if (started === undefined) return undefined;
          const seqText = DecimalText.of(sequence);
          const correlationId = `${request.cellId}/${request.phase}/${stream}/${seqText}`;
          request.sequence = seqText;
          request.correlationId = correlationId;
          request.sentTicks = DecimalText.of(started);
          let pending;
          try {
            pending = this.client
              .requestToChannel(channelName, request)
              // §5.2: the deadline is the phase end plus drainTimeoutMs, from the lane-head tick.
              .timeout(measurement.callTimeout(false, issued))
              .submit<PerfEchoReply>();
          } catch (error) {
            measurement.completeOperation(started, error);
            return undefined;
          }
          // Capture per-call identity before the stream reuses request for the next operation.
          pending.then(
            (reply) => {
              try {
                PayloadPattern.validateIdentity(request, reply, seqText, correlationId);
                measurement.pattern.validate(reply.payload);
                measurement.completeOperation(started);
              } catch (error) {
                measurement.completeOperation(started, error);
              }
            },
            (error: unknown) => {
              measurement.completeOperation(started, error);
            }
          );
          return pending.admitted;
        }
      });
    }
    return runRequestStreams(
      streams,
      () => this.measurement.canIssue,
      (stream) => this.loop(stream),
      (error) => this.measurement.recordDiagnostic(error)
    );
  };

  private loop(stream: number) {
    const { config, measurement } = this;
    const sequence = ++this.sequences[stream];
    const request = measurement.request(stream, sequence);
    const started = measurement.beginOperation(config.mode === 'send' ? 'send' : 'request');
    if (started === undefined) return Promise.resolve();
    request.sentTicks = DecimalText.of(started);
    if (config.mode === 'send') return this.send(request, started);
    // Capture per-call identity before returning so reply validation is independent of subsequent calls.
    const expectedSequence = request.sequence;
    const expectedCorrelationId = request.correlationId;
    const pending = this.client
      .requestToChannel(config.channelName!, request)
      .timeout(measurement.callTimeout())
      .submit<PerfEchoReply>();
    const completed = pending
      .then((reply) => {
        PayloadPattern.validateIdentity(request, reply, expectedSequence, expectedCorrelationId);
        measurement.pattern.validate(reply.payload);
        measurement.completeOperation(started);
      })
      .catch((error: unknown) => {
        measurement.completeOperation(started, error);
      });
    // Admission failure shares the reply failure, whose outcome is recorded once.
    return { admitted: pending.admitted.catch(() => completed), completed };
  }

  private async send(request: PerfEchoRequest, started: bigint): Promise<void> {
    try {
      await this.client.sendToChannel(this.config.channelName!, request).submit();
      this.measurement.completeOperation(started);
    } catch (error) {
      this.measurement.completeOperation(started, error);
    }
  }
}

@Injectable()
export class ChannelSendHandler implements ZLinkSendHandler<PerfEchoRequest> {
  constructor(@Inject(Measurement) private readonly measurement: Measurement) {}

  async handle(request: PerfEchoRequest, _context: ZLinkMessageContext): Promise<void> {
    this.measurement.handlerEnter();
    try {
      this.measurement.validateRequest(request);
      this.measurement.recordFirstSendProbe(request.correlationId);
    } catch (error) {
      this.measurement.recordDiagnostic(error);
      throw error;
    } finally {
      this.measurement.handlerExit();
    }
  }
}

@Injectable()
export class ChannelEchoHandler {
  constructor(@Inject(Measurement) private readonly measurement: Measurement) {}

  async handle(request: PerfEchoRequest, _context: ZLinkMessageContext): Promise<PerfEchoReply> {
    const received = PerfClock.now();
    const measurement = this.measurement;
    measurement.handlerEnter();
    try {
      measurement.validateRequest(request);
      const reply = PayloadPattern.reply(request, received);
      measurement.recordReply(request, received);
      if (measurement.phase === 'setup')
        measurement.setupEvidence = [
          {
            kind: 'typedProbeReply',
            source: 'ZLinkRequestHandler<PerfEchoRequest,PerfEchoReply>',
            observedValue: request.correlationId
          }
        ];
      return reply;
    } catch (error) {
      measurement.recordDiagnostic(error);
      throw error;
    } finally {
      measurement.handlerExit();
    }
  }
}
