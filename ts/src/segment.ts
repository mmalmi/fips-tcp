import { u32 } from "./seq.js";
import { FIPS_VERSION, FlagSet, Flags, Segment, TcpOptionKind } from "./wire.js";

export function buildSegment(
  localPort: number,
  remotePort: number,
  seq: number,
  ack: number,
  window: number,
  mss: number,
  flags: FlagSet,
  payload: Uint8Array,
  windowScale?: number,
): Segment {
  const options = flags.has(Flags.Syn)
    ? [
        { kind: TcpOptionKind.MaxSegmentSize as const, value: mss },
        { kind: TcpOptionKind.FipsVersion as const, version: FIPS_VERSION, reserved: 0 },
        ...(windowScale !== undefined
          ? [{ kind: TcpOptionKind.WindowScale as const, shift: windowScale }]
          : []),
      ]
    : [];
  return new Segment({
    srcPort: localPort,
    dstPort: remotePort,
    seq,
    ...(flags.has(Flags.Ack) ? { ack } : {}),
    flags,
    window,
    options,
    payload,
  });
}

export function resetResponse(incoming: Segment): Segment {
  const hasAck = incoming.ack !== undefined;
  return new Segment({
    srcPort: incoming.dstPort,
    dstPort: incoming.srcPort,
    seq: incoming.ack ?? 0,
    ...(hasAck ? {} : { ack: u32(incoming.seq + incoming.sequenceLength()) }),
    flags: new FlagSet(hasAck ? Flags.Rst : Flags.Rst | Flags.Ack),
    window: 0,
  });
}
