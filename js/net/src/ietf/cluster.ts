/**
 * The MoQ Cluster extension (draft-lcurley-moq-cluster-00).
 *
 * moq-transport carries no routing information, so a namespace advertised through a
 * relay arrives with nothing saying where it came from. The extension adds it:
 *
 * - each endpoint declares its own Hop ID via the RELAY_HOPS Setup Option, which is
 *   also what negotiates the extension;
 * - every advertisement carries the HOP_PATH it traversed and the accumulated
 *   ROUTE_COST of that path, as Key-Value-Pair message parameters.
 *
 * We are a leaf, not a relay: we never forward anybody else's advertisement, so the
 * only path we ever write is our own single hop and the only cost is zero. What we
 * *must* do is declare an identity, because a relay stamps the reserved Hop ID 0
 * ("identifies nothing") on the routes of a peer that declared none. A downstream
 * peer reading 0 has to assume every re-advertisement of that namespace may be a
 * different publisher reusing it, so it tears down whatever it had attached.
 * Re-pricing a route is routine (demand alone does it), which made every relayed
 * subscription to a JS publisher die the moment a subscriber created demand. See
 * `rs/moq-net/src/ietf/subscriber.rs`'s `attach`, and `randomOrigin` in
 * `lite/origin.ts` for the same identity moq-lite has always declared.
 *
 * Negotiated on draft-17+ only, where SETUP is a Key-Value-Pair block an option
 * slots into without touching the message shape.
 *
 * @module
 */

import type { Reader, Writer } from "../stream.ts";
import * as Varint from "../varint.ts";
import type { SetupOptions } from "./parameters.ts";
import { type IetfVersion, Version } from "./version.ts";

/// RELAY_HOPS Setup Option: the sender's own Hop ID, and the signal that it speaks
/// this extension. Odd, so the value is a length-prefixed byte string holding one varint.
export const RELAY_HOPS = 0x40b55n;

/// RELAY_COST Setup Option: what subscribing from the sender costs. Even, so the value
/// is a bare varint. We never declare one; the default price applies.
export const RELAY_COST = 0x40b56n;

/// HOP_PATH message parameter: the ordered Hop IDs an advertisement traversed.
/// Odd, so the value is a length-prefixed byte string of varints.
export const HOP_PATH = 0x40b57n;

/// ROUTE_COST message parameter: the accumulated cost of the advertised path.
/// Even, so the value is a bare varint. Absent means zero, so a free path sends nothing.
export const ROUTE_COST = 0x40b58n;

/// Must match MAX_HOPS in Rust's model/origin.rs.
const MAX_HOPS = 32;

/// Whether a version negotiates this extension.
///
/// Draft-17 is the first with the unified SETUP: a bare Key-Value-Pair block that a new
/// option slots into. Earlier drafts exchange SETUP over the legacy control stream,
/// which this extension does not cover.
export function supported(version: IetfVersion): boolean {
	return version !== Version.DRAFT_14 && version !== Version.DRAFT_15 && version !== Version.DRAFT_16;
}

/// One advertisement's routing information: the path it traversed and what that path costs.
export interface Advert {
	/// The ordered Hop IDs, from the original publisher to the endpoint immediately
	/// upstream of the receiver.
	hops: bigint[];
	/// The accumulated cost of the path. Zero is the default and is not sent.
	cost: bigint;
}

/// What both endpoints declared, on a session where the extension is live.
///
/// Present only when *both* sides sent RELAY_HOPS: a peer that declared none neither
/// sends advertisement parameters nor expects them, so writing them would be a
/// protocol violation in the other direction.
export interface Session {
	/// Our own Hop ID, the single entry of every path we advertise.
	origin: bigint;
	/// The peer's Hop ID. Kept for symmetry with the draft; a leaf excludes nothing.
	peer: bigint;
}

/**
 * Generate a fresh Hop ID: random and non-zero.
 *
 * Zero is reserved for "identifies nothing", which is exactly the value this exists to
 * avoid sending. Capped at 53 bits to match {@link "../lite/origin.ts".randomOrigin},
 * whose cap is load-bearing for older peers; 62 bits are legal on the wire.
 */
export function randomOrigin(): bigint {
	const buf = new BigUint64Array(1);
	crypto.getRandomValues(buf);
	const raw = buf[0] & 0x1f_ffff_ffff_ffffn;
	// Guard against the (astronomically unlikely) zero draw.
	return raw === 0n ? 1n : raw;
}

/// Write our Hop ID into a SETUP parameter block, negotiating the extension.
export function hopsIntoSetup(params: SetupOptions, origin: bigint, version: IetfVersion) {
	if (!supported(version)) return;
	params.setBytes(RELAY_HOPS, varints(version, [origin]));
}

/// Read the peer's Hop ID out of its SETUP, or `undefined` when it did not negotiate.
///
/// A peer that declared the reserved 0 negotiated the extension but withheld its
/// identity, which reads as `0n`: the extension is on, but there is nothing to exclude.
export function hopsFromSetup(params: SetupOptions, version: IetfVersion): bigint | undefined {
	if (!supported(version)) return undefined;

	const bytes = params.getBytes(RELAY_HOPS);
	if (bytes === undefined) return undefined;

	const hops = parseVarints(version, bytes);
	if (hops.length !== 1) {
		throw new Error(`RELAY_HOPS must hold exactly one Hop ID, got ${hops.length}`);
	}
	return hops[0];
}

/**
 * Write the Parameters field of an advertisement.
 *
 * `undefined` writes the empty block a session without the extension expects. Every
 * advertisement on a negotiated session carries HOP_PATH; ROUTE_COST is optional and
 * absent means 0, so a free path sends nothing.
 */
export async function encodeAdvert(w: Writer, version: IetfVersion, advert: Advert | undefined): Promise<void> {
	if (advert === undefined) {
		await w.u53(0);
		return;
	}

	checkHops(advert.hops);

	await w.u53(advert.cost === 0n ? 1 : 2);

	// Ascending types, delta-encoded from draft-16 on; the first is absolute. HOP_PATH
	// (odd) is length-prefixed bytes, ROUTE_COST (even) a bare varint.
	await w.u62(HOP_PATH);
	const hops = varints(version, advert.hops);
	await w.u53(hops.length);
	await w.write(hops);

	if (advert.cost !== 0n) {
		await w.u62(ROUTE_COST - HOP_PATH);
		await w.u62(advert.cost);
	}
}

/**
 * Read the Parameters field of an advertisement. See {@link encodeAdvert}.
 *
 * `negotiated` is session state rather than anything in the message, so the caller
 * supplies it. A negotiated session that omits HOP_PATH is a protocol violation.
 */
export async function decodeAdvert(r: Reader, version: IetfVersion, negotiated: boolean): Promise<Advert | undefined> {
	const count = await r.u53();

	if (!negotiated) {
		// An endpoint must not append these on a session that did not negotiate, and we
		// know no other parameter here, so any is a violation.
		if (count !== 0) {
			throw new Error(`unexpected advertisement parameters on a session without MoQ Cluster: ${count}`);
		}
		return undefined;
	}

	let hops: bigint[] | undefined;
	let cost = 0n;
	let prev = 0n;

	for (let i = 0; i < count; i++) {
		const delta = await r.u62();
		const type = i === 0 ? delta : prev + delta;
		prev = type;

		if (type === HOP_PATH) {
			if (hops !== undefined) throw new Error("duplicate HOP_PATH");
			hops = parseVarints(version, await r.read(await r.u53()));
			checkHops(hops);
		} else if (type === ROUTE_COST) {
			cost = await r.u62();
		} else {
			// Nothing on the wire says how long an unknown value is, so the message
			// cannot be resynchronized past it.
			throw new Error(`unknown advertisement parameter: ${type.toString()}`);
		}
	}

	if (hops === undefined) {
		throw new Error("advertisement on a MoQ Cluster session is missing HOP_PATH");
	}

	return { hops, cost };
}

/// Reject a path that cannot have come from a conforming sender: an empty list, one
/// longer than MAX_HOPS, or a non-zero Hop ID appearing twice (a loop). Duplicate zeros
/// are legal, since 0 identifies nothing.
function checkHops(hops: bigint[]) {
	if (hops.length === 0) {
		throw new Error("hop path must not be empty");
	}
	if (hops.length > MAX_HOPS) {
		throw new Error(`hop count ${hops.length} exceeds maximum ${MAX_HOPS}`);
	}
	for (let i = 0; i < hops.length; i++) {
		if (hops[i] === 0n) continue;
		if (hops.indexOf(hops[i], i + 1) !== -1) {
			throw new Error(`hop path contains a loop: ${hops[i].toString()}`);
		}
	}
}

/// The varints filling a parameter value, written with no count of their own: the
/// parameter's length prefix is what frames them.
function varints(version: IetfVersion, values: bigint[]): Uint8Array {
	const parts = values.map((v) =>
		leadingOnes(version) ? Varint.encodeLeadingOnes(v) : Varint.encodeTo(new ArrayBuffer(8), v),
	);
	const out = new Uint8Array(parts.reduce((n, p) => n + p.length, 0));
	let at = 0;
	for (const part of parts) {
		out.set(part, at);
		at += part.length;
	}
	return out;
}

/// Read varints until the value is exhausted. A short read means the entries did not
/// exactly fill the length, which is a malformed value rather than a truncated one.
function parseVarints(version: IetfVersion, bytes: Uint8Array): bigint[] {
	const values: bigint[] = [];
	let rest = bytes;
	while (rest.length > 0) {
		if (leadingOnes(version)) {
			const [value, remain] = Varint.decodeLeadingOnes(rest);
			values.push(value);
			rest = remain;
		} else {
			const [value, remain] = Varint.decode(rest);
			values.push(BigInt(value));
			rest = remain;
		}
	}
	return values;
}

/// Draft-17+ writes varints in the leading-ones format; mirrors `isLeadingOnes` in stream.ts.
function leadingOnes(version: IetfVersion): boolean {
	return version !== Version.DRAFT_14 && version !== Version.DRAFT_15 && version !== Version.DRAFT_16;
}
