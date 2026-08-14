import * as Ietf from "../ietf/index.ts";
import { Reader, Stream, Writer } from "../stream.ts";

/**
 * Draft-17+ SETUP exchange. Each side opens a uni stream, writes its Setup
 * message, and reads the peer's Setup off an incoming uni stream. The two
 * halves run in parallel and the protocol is symmetric, so both `connect`
 * (client) and `accept` (server) use this same function.
 *
 * Returns the control stream plus whether the peer requires solicitation, which decides
 * whether we announce namespaces unprompted (see the MoQ Solicit extension). We declare it
 * ourselves on every session: we send SUBSCRIBE_NAMESPACE for each prefix we want, so an
 * unsolicited advertisement can tell us nothing we won't have asked for.
 *
 * We also declare a Hop ID (the MoQ Cluster extension), which is what gives the
 * broadcasts we publish an identity a relay can attribute a route to. Without one a
 * relay stamps the reserved "identifies nothing" id on them, and any downstream peer
 * speaking the extension tears its subscription down the first time that route is
 * re-advertised. See `ietf/cluster.ts`.
 */
export async function exchangeSetup(
	transport: WebTransport,
	version: Ietf.IetfVersion,
	implementation: string,
): Promise<{ control: Stream; solicit: boolean | undefined; cluster: Ietf.Cluster.Session | undefined }> {
	const encoder = new TextEncoder();
	const params = new Ietf.SetupOptions();
	params.setBytes(Ietf.SetupOption.Implementation, encoder.encode(implementation));
	Ietf.solicitIntoSetup(params);

	const origin = Ietf.Cluster.randomOrigin();
	Ietf.Cluster.hopsIntoSetup(params, origin, version);

	const setupMsg = new Ietf.Setup({ parameters: params });

	const [writer, received] = await Promise.all([
		sendSetup(transport, version, setupMsg),
		receiveSetup(transport, version),
	]);

	// The extension is live only when both sides declared: a peer that declared none
	// neither sends advertisement parameters nor expects them.
	const peer = Ietf.Cluster.hopsFromSetup(received.setup.parameters, version);

	return {
		control: new Stream({ writer, reader: received.reader }),
		solicit: received.solicit,
		cluster: peer !== undefined ? { origin, peer } : undefined,
	};
}

async function sendSetup(transport: WebTransport, version: Ietf.IetfVersion, setupMsg: Ietf.Setup): Promise<Writer> {
	// Via Writer.open for its deadline: a peer can advertise a stream limit of zero and
	// never raise it, which would otherwise hang the handshake rather than failing it.
	const writer = await Writer.open(transport, { version });
	await writer.u53(Ietf.Setup.id); // 0x2F00 stream type
	await setupMsg.encode(writer, version);
	return writer;
}

async function receiveSetup(
	transport: WebTransport,
	version: Ietf.IetfVersion,
): Promise<{ reader: Reader; solicit: boolean | undefined; setup: Ietf.Setup }> {
	const uniReader = transport.incomingUnidirectionalStreams.getReader() as ReadableStreamDefaultReader<
		ReadableStream<Uint8Array>
	>;
	const next = await uniReader.read();
	uniReader.releaseLock();
	if (next.done) throw new Error("no incoming uni stream for SETUP");

	const reader = new Reader(next.value, undefined, version);

	const streamType = await reader.u53();
	if (streamType !== Ietf.Setup.id) {
		throw new Error(`unexpected stream type on setup uni: 0x${streamType.toString(16)}`);
	}
	const setup = await Ietf.Setup.decode(reader, version);

	return { reader, solicit: Ietf.solicitFromSetup(setup.parameters), setup };
}
