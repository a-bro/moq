import type { Reader, Writer } from "../stream.ts";
import * as Varint from "../varint.ts";
import { type IetfVersion, Version } from "./version.ts";

/// Setup Option key constants (separate namespace from Message Parameters).
export const SetupOption = {
	Path: 1n,
	MaxRequestId: 2n,
	AuthorizationToken: 3n,
	MaxAuthTokenCacheSize: 4n,
	Authority: 5n,
	Implementation: 7n,
	/// SOLICIT, from the MoQ Solicit extension. See `solicit.ts`.
	Solicit: 0x40b5an,
} as const;

/// Setup Options — used in SETUP messages.
///
/// In d14-d16 these are count-prefixed ("Setup Parameters").
/// In d17 these have no count prefix ("Setup Options") and read/write to end of message.
export class SetupOptions {
	vars: Map<bigint, bigint>;
	bytes: Map<bigint, Uint8Array>;

	constructor() {
		this.vars = new Map();
		this.bytes = new Map();
	}

	get size() {
		return this.vars.size + this.bytes.size;
	}

	setBytes(id: bigint, value: Uint8Array) {
		if (id % 2n !== 1n) {
			throw new Error(`invalid parameter id: ${id.toString()}, must be odd`);
		}
		this.bytes.set(id, value);
	}

	setVarint(id: bigint, value: bigint) {
		if (id % 2n !== 0n) {
			throw new Error(`invalid parameter id: ${id.toString()}, must be even`);
		}
		this.vars.set(id, value);
	}

	getBytes(id: bigint): Uint8Array | undefined {
		if (id % 2n !== 1n) {
			throw new Error(`invalid parameter id: ${id.toString()}, must be odd`);
		}
		return this.bytes.get(id);
	}

	getVarint(id: bigint): bigint | undefined {
		if (id % 2n !== 0n) {
			throw new Error(`invalid parameter id: ${id.toString()}, must be even`);
		}
		return this.vars.get(id);
	}

	removeBytes(id: bigint): boolean {
		if (id % 2n !== 1n) {
			throw new Error(`invalid parameter id: ${id.toString()}, must be odd`);
		}
		return this.bytes.delete(id);
	}

	removeVarint(id: bigint): boolean {
		if (id % 2n !== 0n) {
			throw new Error(`invalid parameter id: ${id.toString()}, must be even`);
		}
		return this.vars.delete(id);
	}

	async encode(w: Writer, version: IetfVersion) {
		if (version !== Version.DRAFT_14 && version !== Version.DRAFT_15) {
			// d17+: no count prefix; d16: count prefix
			if (version === Version.DRAFT_16) {
				await w.u53(this.vars.size + this.bytes.size);
			}

			// Delta encoding: collect all keys, sort, encode deltas
			const all: { key: bigint; isVar: boolean }[] = [];
			for (const id of this.vars.keys()) all.push({ key: id, isVar: true });
			for (const id of this.bytes.keys()) all.push({ key: id, isVar: false });
			all.sort((a, b) => (a.key < b.key ? -1 : a.key > b.key ? 1 : 0));

			let prevId = 0n;
			for (let i = 0; i < all.length; i++) {
				const { key, isVar } = all[i];
				const delta = i === 0 ? key : key - prevId;
				prevId = key;
				await w.u62(delta);

				if (isVar) {
					// biome-ignore lint/style/noNonNullAssertion: key is guaranteed to exist in vars map
					await w.u62(this.vars.get(key)!);
				} else {
					// biome-ignore lint/style/noNonNullAssertion: key is guaranteed to exist in bytes map
					const value = this.bytes.get(key)!;
					await w.u53(value.length);
					await w.write(value);
				}
			}
		} else {
			await w.u53(this.vars.size + this.bytes.size);

			for (const [id, value] of this.vars) {
				await w.u62(id);
				await w.u62(value);
			}

			for (const [id, value] of this.bytes) {
				await w.u62(id);
				await w.u53(value.length);
				await w.write(value);
			}
		}
	}

	static async decode(r: Reader, version: IetfVersion): Promise<SetupOptions> {
		const params = new SetupOptions();

		if (version !== Version.DRAFT_14 && version !== Version.DRAFT_15 && version !== Version.DRAFT_16) {
			// d17+: no count prefix, read until reader is done
			let prevType = 0n;
			let i = 0;
			while (!(await r.done())) {
				const delta = await r.u62();
				const id = i === 0 ? delta : prevType + delta;
				prevType = id;
				i++;

				if (id % 2n === 0n) {
					if (params.vars.has(id)) {
						throw new Error(`duplicate parameter id: ${id.toString()}`);
					}
					const varint = await r.u62();
					params.setVarint(id, varint);
				} else {
					if (params.bytes.has(id)) {
						throw new Error(`duplicate parameter id: ${id.toString()}`);
					}
					const size = await r.u53();
					const bytes = await r.read(size);
					params.setBytes(id, bytes);
				}
			}
		} else {
			const count = await r.u53();
			let prevType = 0n;

			for (let i = 0; i < count; i++) {
				let id: bigint;
				if (version === Version.DRAFT_16) {
					const delta = await r.u62();
					id = i === 0 ? delta : prevType + delta;
					prevType = id;
				} else {
					id = await r.u62();
				}

				if (id % 2n === 0n) {
					if (params.vars.has(id)) {
						throw new Error(`duplicate parameter id: ${id.toString()}`);
					}
					const varint = await r.u62();
					params.setVarint(id, varint);
				} else {
					if (params.bytes.has(id)) {
						throw new Error(`duplicate parameter id: ${id.toString()}`);
					}
					const size = await r.u53();
					const bytes = await r.read(size);
					params.setBytes(id, bytes);
				}
			}
		}

		return params;
	}
}

// ---- Message Parameters (used in Subscribe, Publish, Fetch, etc.) ----

/// Message Parameter types, and the drafts each one means something in.
const MsgParam = {
	/// DELIVERY_TIMEOUT through draft-17, OBJECT_DELIVERY_TIMEOUT from draft-19.
	DeliveryTimeout: 0x02n,
	AuthorizationToken: 0x03n,
	/// MAX_CACHE_DURATION at draft-15, RENDEZVOUS_TIMEOUT from draft-17. A varint either way,
	/// so the one accessor below serves both and only its name dates from draft-15.
	MaxCacheDuration: 0x04n,
	/// draft-19+.
	SubgroupDeliveryTimeout: 0x06n,
	Expires: 0x08n,
	LargestObject: 0x09n,
	/// draft-19+.
	FillTimeout: 0x0an,
	/// draft-15 only. A Track Property (DEFAULT_PUBLISHER_PRIORITY) from draft-16 on, which is
	/// why it is absent from the draft-17+ table below.
	PublisherPriority: 0x0en,
	Forward: 0x10n,
	SubscriberPriority: 0x20n,
	/// SUBSCRIPTION_FILTER through draft-17, LOCATION_FILTER from draft-19.
	SubscriptionFilter: 0x21n,
	GroupOrder: 0x22n,
	NewGroupRequest: 0x32n,
} as const;

/// A Location: a Group/Object pair, sent as two consecutive varints (draft-19 §1.4.2).
export type Location = { groupId: bigint; objectId: bigint };

/// A Message Parameter value, in whatever shape its encoding is naturally read and written as.
export type ParamValue = bigint | Uint8Array | Location;

/// How a Message Parameter frames its value at draft-17+.
type ValueEncoding = "uint8" | "varint" | "location" | "bytes";

/// The encoding each Message Parameter's definition specifies, per draft-19 §10.2.
///
/// A type missing from this table cannot be decoded at all, because a draft-17+ parameter carries
/// no length and no parity to infer one from. That is deliberate in the spec: an unknown Message
/// Parameter is a PROTOCOL_VIOLATION, so "there is no need for a mechanism to skip unknown
/// parameters".
const MSG_PARAM_ENCODING = new Map<bigint, ValueEncoding>([
	[MsgParam.DeliveryTimeout, "varint"],
	[MsgParam.AuthorizationToken, "bytes"],
	[MsgParam.MaxCacheDuration, "varint"],
	[MsgParam.SubgroupDeliveryTimeout, "varint"],
	[MsgParam.Expires, "varint"],
	[MsgParam.LargestObject, "location"],
	[MsgParam.FillTimeout, "varint"],
	[MsgParam.Forward, "uint8"],
	[MsgParam.SubscriberPriority, "uint8"],
	[MsgParam.SubscriptionFilter, "bytes"],
	[MsgParam.GroupOrder, "uint8"],
	[MsgParam.NewGroupRequest, "varint"],
]);

/// Whether this version frames parameter values by the Key-Value-Pair parity rule.
///
/// True through draft-16, false from draft-17: #1462 ("Encode Message Parameters as Type-Value
/// pairs") moved Message Parameters off the §1.4.3 Key-Value-Pair structure onto their own, where
/// "the encoding is specified by each parameter definition" rather than by the type's parity.
/// Setup Options stayed Key-Value-Pairs and are unaffected.
function isKeyValuePair(version: IetfVersion): boolean {
	return version === Version.DRAFT_14 || version === Version.DRAFT_15 || version === Version.DRAFT_16;
}

/// Message Parameters: a count-prefixed list of parameters carried by control messages.
///
/// Two wire shapes, and keeping them apart is the whole job of this class:
///
/// - **draft-14/15/16**: Key-Value-Pairs, so the type's *parity* frames the value. Even is a bare
///   varint, odd is a length-prefixed byte string. Types are absolute at draft-14/15 and
///   delta-encoded from draft-16.
/// - **draft-17+**: Type-Value pairs, where each parameter's own definition names its encoding
///   (`MSG_PARAM_ENCODING`). Parity says nothing here. SUBSCRIBER_PRIORITY is "a uint8", so 255
///   goes out as one raw `ff` byte, not as a varint.
///
/// The count prefix and the ascending delta-encoded types are the same in both shapes.
export class Parameters {
	/// Parameter values by type, each in the shape its encoding reads and writes.
	values: Map<bigint, ParamValue>;

	constructor() {
		this.values = new Map();
	}

	#integer(type: bigint): bigint | undefined {
		const v = this.values.get(type);
		return typeof v === "bigint" ? v : undefined;
	}

	// --- Integer accessors ---

	get subscriberPriority(): number | undefined {
		const v = this.#integer(MsgParam.SubscriberPriority);
		return v !== undefined ? Number(v) : undefined;
	}

	set subscriberPriority(v: number) {
		this.values.set(MsgParam.SubscriberPriority, BigInt(v));
	}

	get groupOrder(): number | undefined {
		const v = this.#integer(MsgParam.GroupOrder);
		return v !== undefined ? Number(v) : undefined;
	}

	set groupOrder(v: number) {
		this.values.set(MsgParam.GroupOrder, BigInt(v));
	}

	get forward(): boolean | undefined {
		const v = this.#integer(MsgParam.Forward);
		return v !== undefined ? v !== 0n : undefined;
	}

	set forward(v: boolean) {
		this.values.set(MsgParam.Forward, v ? 1n : 0n);
	}

	get publisherPriority(): number | undefined {
		const v = this.#integer(MsgParam.PublisherPriority);
		return v !== undefined ? Number(v) : undefined;
	}

	set publisherPriority(v: number) {
		this.values.set(MsgParam.PublisherPriority, BigInt(v));
	}

	get expires(): bigint | undefined {
		return this.#integer(MsgParam.Expires);
	}

	set expires(v: bigint) {
		this.values.set(MsgParam.Expires, v);
	}

	get deliveryTimeout(): bigint | undefined {
		return this.#integer(MsgParam.DeliveryTimeout);
	}

	set deliveryTimeout(v: bigint) {
		this.values.set(MsgParam.DeliveryTimeout, v);
	}

	get maxCacheDuration(): bigint | undefined {
		return this.#integer(MsgParam.MaxCacheDuration);
	}

	set maxCacheDuration(v: bigint) {
		this.values.set(MsgParam.MaxCacheDuration, v);
	}

	// --- Structured accessors ---

	get largest(): Location | undefined {
		const v = this.values.get(MsgParam.LargestObject);
		return v !== undefined && typeof v === "object" && "groupId" in v ? v : undefined;
	}

	set largest(v: Location) {
		this.values.set(MsgParam.LargestObject, v);
	}

	get subscriptionFilter(): number | undefined {
		const data = this.values.get(MsgParam.SubscriptionFilter);
		if (!(data instanceof Uint8Array) || data.length === 0) return undefined;
		// The filter type is the leading varint of the value, and every type we speak is small
		// enough to be its own first byte in both varint spellings.
		return data[0];
	}

	set subscriptionFilter(v: number) {
		this.values.set(MsgParam.SubscriptionFilter, new Uint8Array([v]));
	}

	async encode(w: Writer, version: IetfVersion) {
		await w.u53(this.values.size);

		const types = [...this.values.keys()].sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
		const absolute = version === Version.DRAFT_14 || version === Version.DRAFT_15;
		const kvp = isKeyValuePair(version);

		let prev = 0n;
		for (let i = 0; i < types.length; i++) {
			const type = types[i];
			await w.u62(absolute || i === 0 ? type : type - prev);
			prev = type;

			// biome-ignore lint/style/noNonNullAssertion: type came out of this.values
			const value = this.values.get(type)!;
			if (kvp) {
				await Parameters.#encodeKvp(w, type, value);
			} else {
				await Parameters.#encodeValue(w, type, value);
			}
		}
	}

	/// Write a value framed by its type's parity (draft-14/15/16).
	static async #encodeKvp(w: Writer, type: bigint, value: ParamValue) {
		if (type % 2n === 0n) {
			if (typeof value !== "bigint") {
				throw new Error(`message parameter ${type.toString()} is even, so its value must be an integer`);
			}
			await w.u62(value);
			return;
		}

		if (typeof value === "bigint") {
			throw new Error(`message parameter ${type.toString()} is odd, so its value must not be an integer`);
		}

		// An odd type is length-prefixed bytes. A Location is two QUIC varints inside that
		// prefix, which is the one place a Location is not written by the writer itself.
		const bytes = value instanceof Uint8Array ? value : Parameters.#quicLocation(value);
		await w.u53(bytes.length);
		await w.write(bytes);
	}

	/// Write a value framed by its own parameter definition (draft-17+).
	static async #encodeValue(w: Writer, type: bigint, value: ParamValue) {
		const encoding = MSG_PARAM_ENCODING.get(type);
		if (encoding === undefined) {
			throw new Error(`unknown message parameter type: ${type.toString()}`);
		}

		switch (encoding) {
			case "uint8": {
				if (typeof value !== "bigint" || value < 0n || value > 255n) {
					throw new Error(`message parameter ${type.toString()} is a uint8, got: ${String(value)}`);
				}
				await w.u8(Number(value));
				return;
			}
			case "varint": {
				if (typeof value !== "bigint") {
					throw new Error(`message parameter ${type.toString()} is a varint, got: ${String(value)}`);
				}
				await w.u62(value);
				return;
			}
			case "location": {
				if (typeof value !== "object" || !("groupId" in value)) {
					throw new Error(`message parameter ${type.toString()} is a Location, got: ${String(value)}`);
				}
				await w.u62(value.groupId);
				await w.u62(value.objectId);
				return;
			}
			case "bytes": {
				if (!(value instanceof Uint8Array)) {
					throw new Error(`message parameter ${type.toString()} is length-prefixed, got: ${String(value)}`);
				}
				await w.u53(value.length);
				await w.write(value);
				return;
			}
		}
	}

	/// A Location as the two QUIC varints that go inside a draft-14/15/16 length prefix.
	static #quicLocation(value: Location): Uint8Array {
		const group = Varint.encode(Number(value.groupId));
		const object = Varint.encode(Number(value.objectId));
		const out = new Uint8Array(group.length + object.length);
		out.set(group, 0);
		out.set(object, group.length);
		return out;
	}

	static async decode(r: Reader, version: IetfVersion): Promise<Parameters> {
		const count = await r.u53();
		const params = new Parameters();
		const absolute = version === Version.DRAFT_14 || version === Version.DRAFT_15;
		const kvp = isKeyValuePair(version);

		let prev = 0n;
		for (let i = 0; i < count; i++) {
			const delta = await r.u62();
			const type = absolute || i === 0 ? delta : prev + delta;
			prev = type;

			if (params.values.has(type)) {
				throw new Error(`duplicate message parameter id: ${type.toString()}`);
			}

			params.values.set(
				type,
				kvp ? await Parameters.#decodeKvp(r, type) : await Parameters.#decodeValue(r, type),
			);
		}

		return params;
	}

	/// Read a value framed by its type's parity (draft-14/15/16).
	static async #decodeKvp(r: Reader, type: bigint): Promise<ParamValue> {
		if (type % 2n === 0n) {
			return await r.u62();
		}

		const bytes = await r.read(await r.u53());
		if (type !== MsgParam.LargestObject || bytes.length === 0) {
			return bytes;
		}

		const [groupId, rest] = Varint.decode(bytes);
		const [objectId] = Varint.decode(rest);
		return { groupId: BigInt(groupId), objectId: BigInt(objectId) };
	}

	/// Read a value framed by its own parameter definition (draft-17+).
	static async #decodeValue(r: Reader, type: bigint): Promise<ParamValue> {
		const encoding = MSG_PARAM_ENCODING.get(type);
		if (encoding === undefined) {
			// The spec's own remedy, and the only one available: nothing on the wire says how
			// long this value is, so the stream cannot be resynchronized past it.
			throw new Error(`unknown message parameter type: ${type.toString()}`);
		}

		switch (encoding) {
			case "uint8":
				return BigInt(await r.u8());
			case "varint":
				return await r.u62();
			case "location":
				return { groupId: await r.u62(), objectId: await r.u62() };
			case "bytes":
				return await r.read(await r.u53());
		}
	}
}
