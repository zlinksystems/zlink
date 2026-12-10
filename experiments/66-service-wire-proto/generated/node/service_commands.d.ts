import * as $protobuf from "protobufjs";
import Long = require("long");

/** Namespace zlink. */
export namespace zlink {

    /** Namespace experiment. */
    namespace experiment {

        /** Namespace service. */
        namespace service {

            /** Namespace v1. */
            namespace v1 {

                /**
                 * Properties of an ActorRef.
                 * @deprecated Use zlink.experiment.service.v1.ActorRef.$Properties instead.
                 */
                interface IActorRef extends zlink.experiment.service.v1.ActorRef.$Properties {
                }

                /** Represents an ActorRef. */
                class ActorRef {

                    /**
                     * Constructs a new ActorRef.
                     * @param [properties] Properties to set
                     */
                    constructor(properties?: zlink.experiment.service.v1.ActorRef.$Properties);

                    /** Unknown fields preserved while decoding when enabled */
                    $unknowns?: Uint8Array[];

                    /** ActorRef actorId. */
                    actorId: string;

                    /** ActorRef objectGeneration. */
                    objectGeneration: (number|Long);

                    /**
                     * Creates a new ActorRef instance using the specified properties.
                     * @param [properties] Properties to set
                     * @returns ActorRef instance
                     */
                    static create(properties: zlink.experiment.service.v1.ActorRef.$Shape): zlink.experiment.service.v1.ActorRef & zlink.experiment.service.v1.ActorRef.$Shape;
                    static create(properties?: zlink.experiment.service.v1.ActorRef.$Properties): zlink.experiment.service.v1.ActorRef;

                    /**
                     * Encodes the specified ActorRef message. Does not implicitly {@link zlink.experiment.service.v1.ActorRef.verify|verify} messages.
                     * @param message ActorRef message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encode(message: zlink.experiment.service.v1.ActorRef.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Encodes the specified ActorRef message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.ActorRef.verify|verify} messages.
                     * @param message ActorRef message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encodeDelimited(message: zlink.experiment.service.v1.ActorRef.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Decodes an ActorRef message from the specified reader or buffer.
                     * @param reader Reader or buffer to decode from
                     * @param [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.ActorRef & zlink.experiment.service.v1.ActorRef.$Shape} ActorRef
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decode(reader: ($protobuf.Reader|Uint8Array), length?: number): zlink.experiment.service.v1.ActorRef & zlink.experiment.service.v1.ActorRef.$Shape;

                    /**
                     * Decodes an ActorRef message from the specified reader or buffer, length delimited.
                     * @param reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.ActorRef & zlink.experiment.service.v1.ActorRef.$Shape} ActorRef
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decodeDelimited(reader: ($protobuf.Reader|Uint8Array)): zlink.experiment.service.v1.ActorRef & zlink.experiment.service.v1.ActorRef.$Shape;

                    /**
                     * Verifies an ActorRef message.
                     * @param message Plain object to verify
                     * @returns `null` if valid, otherwise the reason why it is not
                     */
                    static verify(message: { [k: string]: any }): (string|null);

                    /**
                     * Creates an ActorRef message from a plain object. Also converts values to their respective internal types.
                     * @param object Plain object
                     * @returns ActorRef
                     */
                    static fromObject(object: { [k: string]: any }): zlink.experiment.service.v1.ActorRef;

                    /**
                     * Creates a plain object from an ActorRef message. Also converts values to other types if specified.
                     * @param message ActorRef
                     * @param [options] Conversion options
                     * @returns Plain object
                     */
                    static toObject(message: zlink.experiment.service.v1.ActorRef, options?: $protobuf.IConversionOptions): { [k: string]: any };

                    /**
                     * Converts this ActorRef to JSON.
                     * @returns JSON object
                     */
                    toJSON(): { [k: string]: any };

                    /**
                     * Gets the type url for ActorRef
                     * @param [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns The type url
                     */
                    static getTypeUrl(prefix?: string): string;
                }

                namespace ActorRef {

                    /** Properties of an ActorRef. */
                    interface $Properties {

                        /** ActorRef actorId */
                        actorId?: (string|null);

                        /** ActorRef objectGeneration */
                        objectGeneration?: (number|Long|null);

                        /** Unknown fields preserved while decoding when enabled */
                        $unknowns?: Uint8Array[];
                    }

                    /** Shape of an ActorRef. */
                    type $Shape = zlink.experiment.service.v1.ActorRef.$Properties;
                }

                /**
                 * Properties of a SpotRef.
                 * @deprecated Use zlink.experiment.service.v1.SpotRef.$Properties instead.
                 */
                interface ISpotRef extends zlink.experiment.service.v1.SpotRef.$Properties {
                }

                /** Represents a SpotRef. */
                class SpotRef {

                    /**
                     * Constructs a new SpotRef.
                     * @param [properties] Properties to set
                     */
                    constructor(properties?: zlink.experiment.service.v1.SpotRef.$Properties);

                    /** Unknown fields preserved while decoding when enabled */
                    $unknowns?: Uint8Array[];

                    /** SpotRef spotId. */
                    spotId: string;

                    /** SpotRef objectGeneration. */
                    objectGeneration: (number|Long);

                    /**
                     * Creates a new SpotRef instance using the specified properties.
                     * @param [properties] Properties to set
                     * @returns SpotRef instance
                     */
                    static create(properties: zlink.experiment.service.v1.SpotRef.$Shape): zlink.experiment.service.v1.SpotRef & zlink.experiment.service.v1.SpotRef.$Shape;
                    static create(properties?: zlink.experiment.service.v1.SpotRef.$Properties): zlink.experiment.service.v1.SpotRef;

                    /**
                     * Encodes the specified SpotRef message. Does not implicitly {@link zlink.experiment.service.v1.SpotRef.verify|verify} messages.
                     * @param message SpotRef message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encode(message: zlink.experiment.service.v1.SpotRef.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Encodes the specified SpotRef message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.SpotRef.verify|verify} messages.
                     * @param message SpotRef message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encodeDelimited(message: zlink.experiment.service.v1.SpotRef.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Decodes a SpotRef message from the specified reader or buffer.
                     * @param reader Reader or buffer to decode from
                     * @param [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.SpotRef & zlink.experiment.service.v1.SpotRef.$Shape} SpotRef
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decode(reader: ($protobuf.Reader|Uint8Array), length?: number): zlink.experiment.service.v1.SpotRef & zlink.experiment.service.v1.SpotRef.$Shape;

                    /**
                     * Decodes a SpotRef message from the specified reader or buffer, length delimited.
                     * @param reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.SpotRef & zlink.experiment.service.v1.SpotRef.$Shape} SpotRef
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decodeDelimited(reader: ($protobuf.Reader|Uint8Array)): zlink.experiment.service.v1.SpotRef & zlink.experiment.service.v1.SpotRef.$Shape;

                    /**
                     * Verifies a SpotRef message.
                     * @param message Plain object to verify
                     * @returns `null` if valid, otherwise the reason why it is not
                     */
                    static verify(message: { [k: string]: any }): (string|null);

                    /**
                     * Creates a SpotRef message from a plain object. Also converts values to their respective internal types.
                     * @param object Plain object
                     * @returns SpotRef
                     */
                    static fromObject(object: { [k: string]: any }): zlink.experiment.service.v1.SpotRef;

                    /**
                     * Creates a plain object from a SpotRef message. Also converts values to other types if specified.
                     * @param message SpotRef
                     * @param [options] Conversion options
                     * @returns Plain object
                     */
                    static toObject(message: zlink.experiment.service.v1.SpotRef, options?: $protobuf.IConversionOptions): { [k: string]: any };

                    /**
                     * Converts this SpotRef to JSON.
                     * @returns JSON object
                     */
                    toJSON(): { [k: string]: any };

                    /**
                     * Gets the type url for SpotRef
                     * @param [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns The type url
                     */
                    static getTypeUrl(prefix?: string): string;
                }

                namespace SpotRef {

                    /** Properties of a SpotRef. */
                    interface $Properties {

                        /** SpotRef spotId */
                        spotId?: (string|null);

                        /** SpotRef objectGeneration */
                        objectGeneration?: (number|Long|null);

                        /** Unknown fields preserved while decoding when enabled */
                        $unknowns?: Uint8Array[];
                    }

                    /** Shape of a SpotRef. */
                    type $Shape = zlink.experiment.service.v1.SpotRef.$Properties;
                }

                /**
                 * Properties of an ActorRouteFence.
                 * @deprecated Use zlink.experiment.service.v1.ActorRouteFence.$Properties instead.
                 */
                interface IActorRouteFence extends zlink.experiment.service.v1.ActorRouteFence.$Properties {
                }

                /** Represents an ActorRouteFence. */
                class ActorRouteFence {

                    /**
                     * Constructs a new ActorRouteFence.
                     * @param [properties] Properties to set
                     */
                    constructor(properties?: zlink.experiment.service.v1.ActorRouteFence.$Properties);

                    /** Unknown fields preserved while decoding when enabled */
                    $unknowns?: Uint8Array[];

                    /** ActorRouteFence actorId. */
                    actorId: string;

                    /** ActorRouteFence actorObjectGeneration. */
                    actorObjectGeneration: (number|Long);

                    /** ActorRouteFence targetNodeRid. */
                    targetNodeRid: Uint8Array;

                    /** ActorRouteFence targetNodeGeneration. */
                    targetNodeGeneration: (number|Long);

                    /** ActorRouteFence expectedAuthorityOwnerGeneration. */
                    expectedAuthorityOwnerGeneration: (number|Long);

                    /** ActorRouteFence expectedOwnerLeaseGeneration. */
                    expectedOwnerLeaseGeneration: (number|Long);

                    /**
                     * Creates a new ActorRouteFence instance using the specified properties.
                     * @param [properties] Properties to set
                     * @returns ActorRouteFence instance
                     */
                    static create(properties: zlink.experiment.service.v1.ActorRouteFence.$Shape): zlink.experiment.service.v1.ActorRouteFence & zlink.experiment.service.v1.ActorRouteFence.$Shape;
                    static create(properties?: zlink.experiment.service.v1.ActorRouteFence.$Properties): zlink.experiment.service.v1.ActorRouteFence;

                    /**
                     * Encodes the specified ActorRouteFence message. Does not implicitly {@link zlink.experiment.service.v1.ActorRouteFence.verify|verify} messages.
                     * @param message ActorRouteFence message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encode(message: zlink.experiment.service.v1.ActorRouteFence.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Encodes the specified ActorRouteFence message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.ActorRouteFence.verify|verify} messages.
                     * @param message ActorRouteFence message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encodeDelimited(message: zlink.experiment.service.v1.ActorRouteFence.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Decodes an ActorRouteFence message from the specified reader or buffer.
                     * @param reader Reader or buffer to decode from
                     * @param [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.ActorRouteFence & zlink.experiment.service.v1.ActorRouteFence.$Shape} ActorRouteFence
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decode(reader: ($protobuf.Reader|Uint8Array), length?: number): zlink.experiment.service.v1.ActorRouteFence & zlink.experiment.service.v1.ActorRouteFence.$Shape;

                    /**
                     * Decodes an ActorRouteFence message from the specified reader or buffer, length delimited.
                     * @param reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.ActorRouteFence & zlink.experiment.service.v1.ActorRouteFence.$Shape} ActorRouteFence
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decodeDelimited(reader: ($protobuf.Reader|Uint8Array)): zlink.experiment.service.v1.ActorRouteFence & zlink.experiment.service.v1.ActorRouteFence.$Shape;

                    /**
                     * Verifies an ActorRouteFence message.
                     * @param message Plain object to verify
                     * @returns `null` if valid, otherwise the reason why it is not
                     */
                    static verify(message: { [k: string]: any }): (string|null);

                    /**
                     * Creates an ActorRouteFence message from a plain object. Also converts values to their respective internal types.
                     * @param object Plain object
                     * @returns ActorRouteFence
                     */
                    static fromObject(object: { [k: string]: any }): zlink.experiment.service.v1.ActorRouteFence;

                    /**
                     * Creates a plain object from an ActorRouteFence message. Also converts values to other types if specified.
                     * @param message ActorRouteFence
                     * @param [options] Conversion options
                     * @returns Plain object
                     */
                    static toObject(message: zlink.experiment.service.v1.ActorRouteFence, options?: $protobuf.IConversionOptions): { [k: string]: any };

                    /**
                     * Converts this ActorRouteFence to JSON.
                     * @returns JSON object
                     */
                    toJSON(): { [k: string]: any };

                    /**
                     * Gets the type url for ActorRouteFence
                     * @param [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns The type url
                     */
                    static getTypeUrl(prefix?: string): string;
                }

                namespace ActorRouteFence {

                    /** Properties of an ActorRouteFence. */
                    interface $Properties {

                        /** ActorRouteFence actorId */
                        actorId?: (string|null);

                        /** ActorRouteFence actorObjectGeneration */
                        actorObjectGeneration?: (number|Long|null);

                        /** ActorRouteFence targetNodeRid */
                        targetNodeRid?: (Uint8Array|null);

                        /** ActorRouteFence targetNodeGeneration */
                        targetNodeGeneration?: (number|Long|null);

                        /** ActorRouteFence expectedAuthorityOwnerGeneration */
                        expectedAuthorityOwnerGeneration?: (number|Long|null);

                        /** ActorRouteFence expectedOwnerLeaseGeneration */
                        expectedOwnerLeaseGeneration?: (number|Long|null);

                        /** Unknown fields preserved while decoding when enabled */
                        $unknowns?: Uint8Array[];
                    }

                    /** Shape of an ActorRouteFence. */
                    type $Shape = zlink.experiment.service.v1.ActorRouteFence.$Properties;
                }

                /**
                 * Properties of a SpotRouteFence.
                 * @deprecated Use zlink.experiment.service.v1.SpotRouteFence.$Properties instead.
                 */
                interface ISpotRouteFence extends zlink.experiment.service.v1.SpotRouteFence.$Properties {
                }

                /** Represents a SpotRouteFence. */
                class SpotRouteFence {

                    /**
                     * Constructs a new SpotRouteFence.
                     * @param [properties] Properties to set
                     */
                    constructor(properties?: zlink.experiment.service.v1.SpotRouteFence.$Properties);

                    /** Unknown fields preserved while decoding when enabled */
                    $unknowns?: Uint8Array[];

                    /** SpotRouteFence spotId. */
                    spotId: string;

                    /** SpotRouteFence spotObjectGeneration. */
                    spotObjectGeneration: (number|Long);

                    /** SpotRouteFence targetNodeRid. */
                    targetNodeRid: Uint8Array;

                    /** SpotRouteFence targetNodeGeneration. */
                    targetNodeGeneration: (number|Long);

                    /** SpotRouteFence expectedAuthorityOwnerGeneration. */
                    expectedAuthorityOwnerGeneration: (number|Long);

                    /** SpotRouteFence expectedOwnerLeaseGeneration. */
                    expectedOwnerLeaseGeneration: (number|Long);

                    /**
                     * Creates a new SpotRouteFence instance using the specified properties.
                     * @param [properties] Properties to set
                     * @returns SpotRouteFence instance
                     */
                    static create(properties: zlink.experiment.service.v1.SpotRouteFence.$Shape): zlink.experiment.service.v1.SpotRouteFence & zlink.experiment.service.v1.SpotRouteFence.$Shape;
                    static create(properties?: zlink.experiment.service.v1.SpotRouteFence.$Properties): zlink.experiment.service.v1.SpotRouteFence;

                    /**
                     * Encodes the specified SpotRouteFence message. Does not implicitly {@link zlink.experiment.service.v1.SpotRouteFence.verify|verify} messages.
                     * @param message SpotRouteFence message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encode(message: zlink.experiment.service.v1.SpotRouteFence.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Encodes the specified SpotRouteFence message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.SpotRouteFence.verify|verify} messages.
                     * @param message SpotRouteFence message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encodeDelimited(message: zlink.experiment.service.v1.SpotRouteFence.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Decodes a SpotRouteFence message from the specified reader or buffer.
                     * @param reader Reader or buffer to decode from
                     * @param [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.SpotRouteFence & zlink.experiment.service.v1.SpotRouteFence.$Shape} SpotRouteFence
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decode(reader: ($protobuf.Reader|Uint8Array), length?: number): zlink.experiment.service.v1.SpotRouteFence & zlink.experiment.service.v1.SpotRouteFence.$Shape;

                    /**
                     * Decodes a SpotRouteFence message from the specified reader or buffer, length delimited.
                     * @param reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.SpotRouteFence & zlink.experiment.service.v1.SpotRouteFence.$Shape} SpotRouteFence
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decodeDelimited(reader: ($protobuf.Reader|Uint8Array)): zlink.experiment.service.v1.SpotRouteFence & zlink.experiment.service.v1.SpotRouteFence.$Shape;

                    /**
                     * Verifies a SpotRouteFence message.
                     * @param message Plain object to verify
                     * @returns `null` if valid, otherwise the reason why it is not
                     */
                    static verify(message: { [k: string]: any }): (string|null);

                    /**
                     * Creates a SpotRouteFence message from a plain object. Also converts values to their respective internal types.
                     * @param object Plain object
                     * @returns SpotRouteFence
                     */
                    static fromObject(object: { [k: string]: any }): zlink.experiment.service.v1.SpotRouteFence;

                    /**
                     * Creates a plain object from a SpotRouteFence message. Also converts values to other types if specified.
                     * @param message SpotRouteFence
                     * @param [options] Conversion options
                     * @returns Plain object
                     */
                    static toObject(message: zlink.experiment.service.v1.SpotRouteFence, options?: $protobuf.IConversionOptions): { [k: string]: any };

                    /**
                     * Converts this SpotRouteFence to JSON.
                     * @returns JSON object
                     */
                    toJSON(): { [k: string]: any };

                    /**
                     * Gets the type url for SpotRouteFence
                     * @param [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns The type url
                     */
                    static getTypeUrl(prefix?: string): string;
                }

                namespace SpotRouteFence {

                    /** Properties of a SpotRouteFence. */
                    interface $Properties {

                        /** SpotRouteFence spotId */
                        spotId?: (string|null);

                        /** SpotRouteFence spotObjectGeneration */
                        spotObjectGeneration?: (number|Long|null);

                        /** SpotRouteFence targetNodeRid */
                        targetNodeRid?: (Uint8Array|null);

                        /** SpotRouteFence targetNodeGeneration */
                        targetNodeGeneration?: (number|Long|null);

                        /** SpotRouteFence expectedAuthorityOwnerGeneration */
                        expectedAuthorityOwnerGeneration?: (number|Long|null);

                        /** SpotRouteFence expectedOwnerLeaseGeneration */
                        expectedOwnerLeaseGeneration?: (number|Long|null);

                        /** Unknown fields preserved while decoding when enabled */
                        $unknowns?: Uint8Array[];
                    }

                    /** Shape of a SpotRouteFence. */
                    type $Shape = zlink.experiment.service.v1.SpotRouteFence.$Properties;
                }

                /**
                 * Properties of an ActorJoin.
                 * @deprecated Use zlink.experiment.service.v1.ActorJoin.$Properties instead.
                 */
                interface IActorJoin extends zlink.experiment.service.v1.ActorJoin.$Properties {
                }

                /** Represents an ActorJoin. */
                class ActorJoin {

                    /**
                     * Constructs a new ActorJoin.
                     * @param [properties] Properties to set
                     */
                    constructor(properties?: zlink.experiment.service.v1.ActorJoin.$Properties);

                    /** Unknown fields preserved while decoding when enabled */
                    $unknowns?: Uint8Array[];

                    /** ActorJoin correlation. */
                    correlation: (number|Long);

                    /** ActorJoin actor. */
                    actor?: (zlink.experiment.service.v1.ActorRouteFence.$Properties|null);

                    /** ActorJoin entry. */
                    entry?: (boolean|null);

                    /** ActorJoin targetSpot. */
                    targetSpot?: (zlink.experiment.service.v1.SpotRouteFence.$Properties|null);

                    /**
                     * Creates a new ActorJoin instance using the specified properties.
                     * @param [properties] Properties to set
                     * @returns ActorJoin instance
                     */
                    static create(properties: zlink.experiment.service.v1.ActorJoin.$Shape): zlink.experiment.service.v1.ActorJoin & zlink.experiment.service.v1.ActorJoin.$Shape;
                    static create(properties?: zlink.experiment.service.v1.ActorJoin.$Properties): zlink.experiment.service.v1.ActorJoin;

                    /**
                     * Encodes the specified ActorJoin message. Does not implicitly {@link zlink.experiment.service.v1.ActorJoin.verify|verify} messages.
                     * @param message ActorJoin message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encode(message: zlink.experiment.service.v1.ActorJoin.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Encodes the specified ActorJoin message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.ActorJoin.verify|verify} messages.
                     * @param message ActorJoin message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encodeDelimited(message: zlink.experiment.service.v1.ActorJoin.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Decodes an ActorJoin message from the specified reader or buffer.
                     * @param reader Reader or buffer to decode from
                     * @param [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.ActorJoin & zlink.experiment.service.v1.ActorJoin.$Shape} ActorJoin
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decode(reader: ($protobuf.Reader|Uint8Array), length?: number): zlink.experiment.service.v1.ActorJoin & zlink.experiment.service.v1.ActorJoin.$Shape;

                    /**
                     * Decodes an ActorJoin message from the specified reader or buffer, length delimited.
                     * @param reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.ActorJoin & zlink.experiment.service.v1.ActorJoin.$Shape} ActorJoin
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decodeDelimited(reader: ($protobuf.Reader|Uint8Array)): zlink.experiment.service.v1.ActorJoin & zlink.experiment.service.v1.ActorJoin.$Shape;

                    /**
                     * Verifies an ActorJoin message.
                     * @param message Plain object to verify
                     * @returns `null` if valid, otherwise the reason why it is not
                     */
                    static verify(message: { [k: string]: any }): (string|null);

                    /**
                     * Creates an ActorJoin message from a plain object. Also converts values to their respective internal types.
                     * @param object Plain object
                     * @returns ActorJoin
                     */
                    static fromObject(object: { [k: string]: any }): zlink.experiment.service.v1.ActorJoin;

                    /**
                     * Creates a plain object from an ActorJoin message. Also converts values to other types if specified.
                     * @param message ActorJoin
                     * @param [options] Conversion options
                     * @returns Plain object
                     */
                    static toObject(message: zlink.experiment.service.v1.ActorJoin, options?: $protobuf.IConversionOptions): { [k: string]: any };

                    /**
                     * Converts this ActorJoin to JSON.
                     * @returns JSON object
                     */
                    toJSON(): { [k: string]: any };

                    /**
                     * Gets the type url for ActorJoin
                     * @param [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns The type url
                     */
                    static getTypeUrl(prefix?: string): string;
                }

                namespace ActorJoin {

                    /** Properties of an ActorJoin. */
                    interface $Properties {

                        /** ActorJoin correlation */
                        correlation?: (number|Long|null);

                        /** ActorJoin actor */
                        actor?: (zlink.experiment.service.v1.ActorRouteFence.$Properties|null);

                        /** ActorJoin entry */
                        entry?: (boolean|null);

                        /** ActorJoin targetSpot */
                        targetSpot?: (zlink.experiment.service.v1.SpotRouteFence.$Properties|null);

                        /** Unknown fields preserved while decoding when enabled */
                        $unknowns?: Uint8Array[];
                    }

                    /** Shape of an ActorJoin. */
                    type $Shape = zlink.experiment.service.v1.ActorJoin.$Properties;
                }

                /**
                 * Properties of a RelocationId.
                 * @deprecated Use zlink.experiment.service.v1.RelocationId.$Properties instead.
                 */
                interface IRelocationId extends zlink.experiment.service.v1.RelocationId.$Properties {
                }

                /** Represents a RelocationId. */
                class RelocationId {

                    /**
                     * Constructs a new RelocationId.
                     * @param [properties] Properties to set
                     */
                    constructor(properties?: zlink.experiment.service.v1.RelocationId.$Properties);

                    /** Unknown fields preserved while decoding when enabled */
                    $unknowns?: Uint8Array[];

                    /** RelocationId high. */
                    high?: (number|Long|null);

                    /** RelocationId low. */
                    low?: (number|Long|null);

                    /**
                     * Creates a new RelocationId instance using the specified properties.
                     * @param [properties] Properties to set
                     * @returns RelocationId instance
                     */
                    static create(properties: zlink.experiment.service.v1.RelocationId.$Shape): zlink.experiment.service.v1.RelocationId & zlink.experiment.service.v1.RelocationId.$Shape;
                    static create(properties?: zlink.experiment.service.v1.RelocationId.$Properties): zlink.experiment.service.v1.RelocationId;

                    /**
                     * Encodes the specified RelocationId message. Does not implicitly {@link zlink.experiment.service.v1.RelocationId.verify|verify} messages.
                     * @param message RelocationId message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encode(message: zlink.experiment.service.v1.RelocationId.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Encodes the specified RelocationId message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.RelocationId.verify|verify} messages.
                     * @param message RelocationId message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encodeDelimited(message: zlink.experiment.service.v1.RelocationId.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Decodes a RelocationId message from the specified reader or buffer.
                     * @param reader Reader or buffer to decode from
                     * @param [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.RelocationId & zlink.experiment.service.v1.RelocationId.$Shape} RelocationId
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decode(reader: ($protobuf.Reader|Uint8Array), length?: number): zlink.experiment.service.v1.RelocationId & zlink.experiment.service.v1.RelocationId.$Shape;

                    /**
                     * Decodes a RelocationId message from the specified reader or buffer, length delimited.
                     * @param reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.RelocationId & zlink.experiment.service.v1.RelocationId.$Shape} RelocationId
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decodeDelimited(reader: ($protobuf.Reader|Uint8Array)): zlink.experiment.service.v1.RelocationId & zlink.experiment.service.v1.RelocationId.$Shape;

                    /**
                     * Verifies a RelocationId message.
                     * @param message Plain object to verify
                     * @returns `null` if valid, otherwise the reason why it is not
                     */
                    static verify(message: { [k: string]: any }): (string|null);

                    /**
                     * Creates a RelocationId message from a plain object. Also converts values to their respective internal types.
                     * @param object Plain object
                     * @returns RelocationId
                     */
                    static fromObject(object: { [k: string]: any }): zlink.experiment.service.v1.RelocationId;

                    /**
                     * Creates a plain object from a RelocationId message. Also converts values to other types if specified.
                     * @param message RelocationId
                     * @param [options] Conversion options
                     * @returns Plain object
                     */
                    static toObject(message: zlink.experiment.service.v1.RelocationId, options?: $protobuf.IConversionOptions): { [k: string]: any };

                    /**
                     * Converts this RelocationId to JSON.
                     * @returns JSON object
                     */
                    toJSON(): { [k: string]: any };

                    /**
                     * Gets the type url for RelocationId
                     * @param [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns The type url
                     */
                    static getTypeUrl(prefix?: string): string;
                }

                namespace RelocationId {

                    /** Properties of a RelocationId. */
                    interface $Properties {

                        /** RelocationId high */
                        high?: (number|Long|null);

                        /** RelocationId low */
                        low?: (number|Long|null);

                        /** Unknown fields preserved while decoding when enabled */
                        $unknowns?: Uint8Array[];
                    }

                    /** Shape of a RelocationId. */
                    type $Shape = zlink.experiment.service.v1.RelocationId.$Properties;
                }

                /**
                 * Properties of a RelocationCoordinatorFence.
                 * @deprecated Use zlink.experiment.service.v1.RelocationCoordinatorFence.$Properties instead.
                 */
                interface IRelocationCoordinatorFence extends zlink.experiment.service.v1.RelocationCoordinatorFence.$Properties {
                }

                /** Represents a RelocationCoordinatorFence. */
                class RelocationCoordinatorFence {

                    /**
                     * Constructs a new RelocationCoordinatorFence.
                     * @param [properties] Properties to set
                     */
                    constructor(properties?: zlink.experiment.service.v1.RelocationCoordinatorFence.$Properties);

                    /** Unknown fields preserved while decoding when enabled */
                    $unknowns?: Uint8Array[];

                    /** RelocationCoordinatorFence coordinatorOwnerId. */
                    coordinatorOwnerId: string;

                    /** RelocationCoordinatorFence coordinatorLeaseGeneration. */
                    coordinatorLeaseGeneration: (number|Long);

                    /** RelocationCoordinatorFence coordinatorNodeRid. */
                    coordinatorNodeRid: Uint8Array;

                    /** RelocationCoordinatorFence coordinatorNodeGeneration. */
                    coordinatorNodeGeneration: (number|Long);

                    /** RelocationCoordinatorFence expectedAuthorityStoreVersion. */
                    expectedAuthorityStoreVersion: string;

                    /**
                     * Creates a new RelocationCoordinatorFence instance using the specified properties.
                     * @param [properties] Properties to set
                     * @returns RelocationCoordinatorFence instance
                     */
                    static create(properties: zlink.experiment.service.v1.RelocationCoordinatorFence.$Shape): zlink.experiment.service.v1.RelocationCoordinatorFence & zlink.experiment.service.v1.RelocationCoordinatorFence.$Shape;
                    static create(properties?: zlink.experiment.service.v1.RelocationCoordinatorFence.$Properties): zlink.experiment.service.v1.RelocationCoordinatorFence;

                    /**
                     * Encodes the specified RelocationCoordinatorFence message. Does not implicitly {@link zlink.experiment.service.v1.RelocationCoordinatorFence.verify|verify} messages.
                     * @param message RelocationCoordinatorFence message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encode(message: zlink.experiment.service.v1.RelocationCoordinatorFence.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Encodes the specified RelocationCoordinatorFence message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.RelocationCoordinatorFence.verify|verify} messages.
                     * @param message RelocationCoordinatorFence message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encodeDelimited(message: zlink.experiment.service.v1.RelocationCoordinatorFence.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Decodes a RelocationCoordinatorFence message from the specified reader or buffer.
                     * @param reader Reader or buffer to decode from
                     * @param [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.RelocationCoordinatorFence & zlink.experiment.service.v1.RelocationCoordinatorFence.$Shape} RelocationCoordinatorFence
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decode(reader: ($protobuf.Reader|Uint8Array), length?: number): zlink.experiment.service.v1.RelocationCoordinatorFence & zlink.experiment.service.v1.RelocationCoordinatorFence.$Shape;

                    /**
                     * Decodes a RelocationCoordinatorFence message from the specified reader or buffer, length delimited.
                     * @param reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.RelocationCoordinatorFence & zlink.experiment.service.v1.RelocationCoordinatorFence.$Shape} RelocationCoordinatorFence
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decodeDelimited(reader: ($protobuf.Reader|Uint8Array)): zlink.experiment.service.v1.RelocationCoordinatorFence & zlink.experiment.service.v1.RelocationCoordinatorFence.$Shape;

                    /**
                     * Verifies a RelocationCoordinatorFence message.
                     * @param message Plain object to verify
                     * @returns `null` if valid, otherwise the reason why it is not
                     */
                    static verify(message: { [k: string]: any }): (string|null);

                    /**
                     * Creates a RelocationCoordinatorFence message from a plain object. Also converts values to their respective internal types.
                     * @param object Plain object
                     * @returns RelocationCoordinatorFence
                     */
                    static fromObject(object: { [k: string]: any }): zlink.experiment.service.v1.RelocationCoordinatorFence;

                    /**
                     * Creates a plain object from a RelocationCoordinatorFence message. Also converts values to other types if specified.
                     * @param message RelocationCoordinatorFence
                     * @param [options] Conversion options
                     * @returns Plain object
                     */
                    static toObject(message: zlink.experiment.service.v1.RelocationCoordinatorFence, options?: $protobuf.IConversionOptions): { [k: string]: any };

                    /**
                     * Converts this RelocationCoordinatorFence to JSON.
                     * @returns JSON object
                     */
                    toJSON(): { [k: string]: any };

                    /**
                     * Gets the type url for RelocationCoordinatorFence
                     * @param [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns The type url
                     */
                    static getTypeUrl(prefix?: string): string;
                }

                namespace RelocationCoordinatorFence {

                    /** Properties of a RelocationCoordinatorFence. */
                    interface $Properties {

                        /** RelocationCoordinatorFence coordinatorOwnerId */
                        coordinatorOwnerId?: (string|null);

                        /** RelocationCoordinatorFence coordinatorLeaseGeneration */
                        coordinatorLeaseGeneration?: (number|Long|null);

                        /** RelocationCoordinatorFence coordinatorNodeRid */
                        coordinatorNodeRid?: (Uint8Array|null);

                        /** RelocationCoordinatorFence coordinatorNodeGeneration */
                        coordinatorNodeGeneration?: (number|Long|null);

                        /** RelocationCoordinatorFence expectedAuthorityStoreVersion */
                        expectedAuthorityStoreVersion?: (string|null);

                        /** Unknown fields preserved while decoding when enabled */
                        $unknowns?: Uint8Array[];
                    }

                    /** Shape of a RelocationCoordinatorFence. */
                    type $Shape = zlink.experiment.service.v1.RelocationCoordinatorFence.$Properties;
                }

                /**
                 * Properties of a RelocationTargetFence.
                 * @deprecated Use zlink.experiment.service.v1.RelocationTargetFence.$Properties instead.
                 */
                interface IRelocationTargetFence extends zlink.experiment.service.v1.RelocationTargetFence.$Properties {
                }

                /** Represents a RelocationTargetFence. */
                class RelocationTargetFence {

                    /**
                     * Constructs a new RelocationTargetFence.
                     * @param [properties] Properties to set
                     */
                    constructor(properties?: zlink.experiment.service.v1.RelocationTargetFence.$Properties);

                    /** Unknown fields preserved while decoding when enabled */
                    $unknowns?: Uint8Array[];

                    /** RelocationTargetFence targetNodeRid. */
                    targetNodeRid: Uint8Array;

                    /** RelocationTargetFence targetNodeGeneration. */
                    targetNodeGeneration: (number|Long);

                    /** RelocationTargetFence targetOwnerId. */
                    targetOwnerId: string;

                    /** RelocationTargetFence targetOwnerLeaseGeneration. */
                    targetOwnerLeaseGeneration: (number|Long);

                    /**
                     * Creates a new RelocationTargetFence instance using the specified properties.
                     * @param [properties] Properties to set
                     * @returns RelocationTargetFence instance
                     */
                    static create(properties: zlink.experiment.service.v1.RelocationTargetFence.$Shape): zlink.experiment.service.v1.RelocationTargetFence & zlink.experiment.service.v1.RelocationTargetFence.$Shape;
                    static create(properties?: zlink.experiment.service.v1.RelocationTargetFence.$Properties): zlink.experiment.service.v1.RelocationTargetFence;

                    /**
                     * Encodes the specified RelocationTargetFence message. Does not implicitly {@link zlink.experiment.service.v1.RelocationTargetFence.verify|verify} messages.
                     * @param message RelocationTargetFence message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encode(message: zlink.experiment.service.v1.RelocationTargetFence.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Encodes the specified RelocationTargetFence message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.RelocationTargetFence.verify|verify} messages.
                     * @param message RelocationTargetFence message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encodeDelimited(message: zlink.experiment.service.v1.RelocationTargetFence.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Decodes a RelocationTargetFence message from the specified reader or buffer.
                     * @param reader Reader or buffer to decode from
                     * @param [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.RelocationTargetFence & zlink.experiment.service.v1.RelocationTargetFence.$Shape} RelocationTargetFence
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decode(reader: ($protobuf.Reader|Uint8Array), length?: number): zlink.experiment.service.v1.RelocationTargetFence & zlink.experiment.service.v1.RelocationTargetFence.$Shape;

                    /**
                     * Decodes a RelocationTargetFence message from the specified reader or buffer, length delimited.
                     * @param reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.RelocationTargetFence & zlink.experiment.service.v1.RelocationTargetFence.$Shape} RelocationTargetFence
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decodeDelimited(reader: ($protobuf.Reader|Uint8Array)): zlink.experiment.service.v1.RelocationTargetFence & zlink.experiment.service.v1.RelocationTargetFence.$Shape;

                    /**
                     * Verifies a RelocationTargetFence message.
                     * @param message Plain object to verify
                     * @returns `null` if valid, otherwise the reason why it is not
                     */
                    static verify(message: { [k: string]: any }): (string|null);

                    /**
                     * Creates a RelocationTargetFence message from a plain object. Also converts values to their respective internal types.
                     * @param object Plain object
                     * @returns RelocationTargetFence
                     */
                    static fromObject(object: { [k: string]: any }): zlink.experiment.service.v1.RelocationTargetFence;

                    /**
                     * Creates a plain object from a RelocationTargetFence message. Also converts values to other types if specified.
                     * @param message RelocationTargetFence
                     * @param [options] Conversion options
                     * @returns Plain object
                     */
                    static toObject(message: zlink.experiment.service.v1.RelocationTargetFence, options?: $protobuf.IConversionOptions): { [k: string]: any };

                    /**
                     * Converts this RelocationTargetFence to JSON.
                     * @returns JSON object
                     */
                    toJSON(): { [k: string]: any };

                    /**
                     * Gets the type url for RelocationTargetFence
                     * @param [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns The type url
                     */
                    static getTypeUrl(prefix?: string): string;
                }

                namespace RelocationTargetFence {

                    /** Properties of a RelocationTargetFence. */
                    interface $Properties {

                        /** RelocationTargetFence targetNodeRid */
                        targetNodeRid?: (Uint8Array|null);

                        /** RelocationTargetFence targetNodeGeneration */
                        targetNodeGeneration?: (number|Long|null);

                        /** RelocationTargetFence targetOwnerId */
                        targetOwnerId?: (string|null);

                        /** RelocationTargetFence targetOwnerLeaseGeneration */
                        targetOwnerLeaseGeneration?: (number|Long|null);

                        /** Unknown fields preserved while decoding when enabled */
                        $unknowns?: Uint8Array[];
                    }

                    /** Shape of a RelocationTargetFence. */
                    type $Shape = zlink.experiment.service.v1.RelocationTargetFence.$Properties;
                }

                /** RelocationRole enum. */
                enum RelocationRole {

                    /** RELOCATION_ROLE_UNSPECIFIED value */
                    RELOCATION_ROLE_UNSPECIFIED = 0,

                    /** RELOCATION_ROLE_SOURCE value */
                    RELOCATION_ROLE_SOURCE = 2,

                    /** RELOCATION_ROLE_TARGET value */
                    RELOCATION_ROLE_TARGET = 3,

                    /** RELOCATION_ROLE_COORDINATOR value */
                    RELOCATION_ROLE_COORDINATOR = 4
                }

                /**
                 * Properties of a RelocationObjectIdentity.
                 * @deprecated Use zlink.experiment.service.v1.RelocationObjectIdentity.$Properties instead.
                 */
                interface IRelocationObjectIdentity extends zlink.experiment.service.v1.RelocationObjectIdentity.$Properties {
                }

                /** Represents a RelocationObjectIdentity. */
                class RelocationObjectIdentity {

                    /**
                     * Constructs a new RelocationObjectIdentity.
                     * @param [properties] Properties to set
                     */
                    constructor(properties?: zlink.experiment.service.v1.RelocationObjectIdentity.$Properties);

                    /** Unknown fields preserved while decoding when enabled */
                    $unknowns?: Uint8Array[];

                    /** RelocationObjectIdentity case_1. */
                    case_1?: (zlink.experiment.service.v1.RelocationObjectIdentity.Case1.$Properties|null);

                    /** RelocationObjectIdentity case_2. */
                    case_2?: (zlink.experiment.service.v1.RelocationObjectIdentity.Case2.$Properties|null);

                    /** RelocationObjectIdentity case_3. */
                    case_3?: (zlink.experiment.service.v1.RelocationObjectIdentity.Case3.$Properties|null);

                    /** RelocationObjectIdentity selectedCase. */
                    selectedCase?: ("case_1"|"case_2"|"case_3");

                    /**
                     * Creates a new RelocationObjectIdentity instance using the specified properties.
                     * @param [properties] Properties to set
                     * @returns RelocationObjectIdentity instance
                     */
                    static create(properties: zlink.experiment.service.v1.RelocationObjectIdentity.$Shape): zlink.experiment.service.v1.RelocationObjectIdentity & zlink.experiment.service.v1.RelocationObjectIdentity.$Shape;
                    static create(properties?: zlink.experiment.service.v1.RelocationObjectIdentity.$Properties): zlink.experiment.service.v1.RelocationObjectIdentity;

                    /**
                     * Encodes the specified RelocationObjectIdentity message. Does not implicitly {@link zlink.experiment.service.v1.RelocationObjectIdentity.verify|verify} messages.
                     * @param message RelocationObjectIdentity message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encode(message: zlink.experiment.service.v1.RelocationObjectIdentity.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Encodes the specified RelocationObjectIdentity message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.RelocationObjectIdentity.verify|verify} messages.
                     * @param message RelocationObjectIdentity message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encodeDelimited(message: zlink.experiment.service.v1.RelocationObjectIdentity.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Decodes a RelocationObjectIdentity message from the specified reader or buffer.
                     * @param reader Reader or buffer to decode from
                     * @param [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.RelocationObjectIdentity & zlink.experiment.service.v1.RelocationObjectIdentity.$Shape} RelocationObjectIdentity
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decode(reader: ($protobuf.Reader|Uint8Array), length?: number): zlink.experiment.service.v1.RelocationObjectIdentity & zlink.experiment.service.v1.RelocationObjectIdentity.$Shape;

                    /**
                     * Decodes a RelocationObjectIdentity message from the specified reader or buffer, length delimited.
                     * @param reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.RelocationObjectIdentity & zlink.experiment.service.v1.RelocationObjectIdentity.$Shape} RelocationObjectIdentity
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decodeDelimited(reader: ($protobuf.Reader|Uint8Array)): zlink.experiment.service.v1.RelocationObjectIdentity & zlink.experiment.service.v1.RelocationObjectIdentity.$Shape;

                    /**
                     * Verifies a RelocationObjectIdentity message.
                     * @param message Plain object to verify
                     * @returns `null` if valid, otherwise the reason why it is not
                     */
                    static verify(message: { [k: string]: any }): (string|null);

                    /**
                     * Creates a RelocationObjectIdentity message from a plain object. Also converts values to their respective internal types.
                     * @param object Plain object
                     * @returns RelocationObjectIdentity
                     */
                    static fromObject(object: { [k: string]: any }): zlink.experiment.service.v1.RelocationObjectIdentity;

                    /**
                     * Creates a plain object from a RelocationObjectIdentity message. Also converts values to other types if specified.
                     * @param message RelocationObjectIdentity
                     * @param [options] Conversion options
                     * @returns Plain object
                     */
                    static toObject(message: zlink.experiment.service.v1.RelocationObjectIdentity, options?: $protobuf.IConversionOptions): { [k: string]: any };

                    /**
                     * Converts this RelocationObjectIdentity to JSON.
                     * @returns JSON object
                     */
                    toJSON(): { [k: string]: any };

                    /**
                     * Gets the type url for RelocationObjectIdentity
                     * @param [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns The type url
                     */
                    static getTypeUrl(prefix?: string): string;
                }

                namespace RelocationObjectIdentity {

                    /** Properties of a RelocationObjectIdentity. */
                    interface $Properties {

                        /** RelocationObjectIdentity case_1 */
                        case_1?: (zlink.experiment.service.v1.RelocationObjectIdentity.Case1.$Properties|null);

                        /** RelocationObjectIdentity case_2 */
                        case_2?: (zlink.experiment.service.v1.RelocationObjectIdentity.Case2.$Properties|null);

                        /** RelocationObjectIdentity case_3 */
                        case_3?: (zlink.experiment.service.v1.RelocationObjectIdentity.Case3.$Properties|null);

                        /** RelocationObjectIdentity selectedCase */
                        selectedCase?: ("case_1"|"case_2"|"case_3");

                        /** Unknown fields preserved while decoding when enabled */
                        $unknowns?: Uint8Array[];
                    }

                    /** Narrowed shape of a RelocationObjectIdentity. */
                    type $Shape = {
                      case_1?: zlink.experiment.service.v1.RelocationObjectIdentity.Case1.$Shape|null;
                      case_2?: zlink.experiment.service.v1.RelocationObjectIdentity.Case2.$Shape|null;
                      case_3?: zlink.experiment.service.v1.RelocationObjectIdentity.Case3.$Shape|null;
                      $unknowns?: Uint8Array[];
                    } & (
                      ({ selectedCase?: undefined; case_1?: null; case_2?: null; case_3?: null }|{ selectedCase?: "case_1"; case_1: zlink.experiment.service.v1.RelocationObjectIdentity.Case1.$Shape; case_2?: null; case_3?: null }|{ selectedCase?: "case_2"; case_1?: null; case_2: zlink.experiment.service.v1.RelocationObjectIdentity.Case2.$Shape; case_3?: null }|{ selectedCase?: "case_3"; case_1?: null; case_2?: null; case_3: zlink.experiment.service.v1.RelocationObjectIdentity.Case3.$Shape })
                    );

                    /**
                     * Properties of a Case1.
                     * @deprecated Use zlink.experiment.service.v1.RelocationObjectIdentity.Case1.$Properties instead.
                     */
                    interface ICase1 extends zlink.experiment.service.v1.RelocationObjectIdentity.Case1.$Properties {
                    }

                    /** Represents a Case1. */
                    class Case1 {

                        /**
                         * Constructs a new Case1.
                         * @param [properties] Properties to set
                         */
                        constructor(properties?: zlink.experiment.service.v1.RelocationObjectIdentity.Case1.$Properties);

                        /** Unknown fields preserved while decoding when enabled */
                        $unknowns?: Uint8Array[];

                        /** Case1 actorId. */
                        actorId: string;

                        /** Case1 actorObjectGeneration. */
                        actorObjectGeneration: (number|Long);

                        /** Case1 expectedAuthorityOwnerGeneration. */
                        expectedAuthorityOwnerGeneration: (number|Long);

                        /**
                         * Creates a new Case1 instance using the specified properties.
                         * @param [properties] Properties to set
                         * @returns Case1 instance
                         */
                        static create(properties: zlink.experiment.service.v1.RelocationObjectIdentity.Case1.$Shape): zlink.experiment.service.v1.RelocationObjectIdentity.Case1 & zlink.experiment.service.v1.RelocationObjectIdentity.Case1.$Shape;
                        static create(properties?: zlink.experiment.service.v1.RelocationObjectIdentity.Case1.$Properties): zlink.experiment.service.v1.RelocationObjectIdentity.Case1;

                        /**
                         * Encodes the specified Case1 message. Does not implicitly {@link zlink.experiment.service.v1.RelocationObjectIdentity.Case1.verify|verify} messages.
                         * @param message Case1 message or plain object to encode
                         * @param [writer] Writer to encode to
                         * @returns Writer
                         */
                        static encode(message: zlink.experiment.service.v1.RelocationObjectIdentity.Case1.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                        /**
                         * Encodes the specified Case1 message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.RelocationObjectIdentity.Case1.verify|verify} messages.
                         * @param message Case1 message or plain object to encode
                         * @param [writer] Writer to encode to
                         * @returns Writer
                         */
                        static encodeDelimited(message: zlink.experiment.service.v1.RelocationObjectIdentity.Case1.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                        /**
                         * Decodes a Case1 message from the specified reader or buffer.
                         * @param reader Reader or buffer to decode from
                         * @param [length] Message length if known beforehand
                         * @returns {zlink.experiment.service.v1.RelocationObjectIdentity.Case1 & zlink.experiment.service.v1.RelocationObjectIdentity.Case1.$Shape} Case1
                         * @throws {Error} If the payload is not a reader or valid buffer
                         * @throws {$protobuf.util.ProtocolError} If required fields are missing
                         */
                        static decode(reader: ($protobuf.Reader|Uint8Array), length?: number): zlink.experiment.service.v1.RelocationObjectIdentity.Case1 & zlink.experiment.service.v1.RelocationObjectIdentity.Case1.$Shape;

                        /**
                         * Decodes a Case1 message from the specified reader or buffer, length delimited.
                         * @param reader Reader or buffer to decode from
                         * @returns {zlink.experiment.service.v1.RelocationObjectIdentity.Case1 & zlink.experiment.service.v1.RelocationObjectIdentity.Case1.$Shape} Case1
                         * @throws {Error} If the payload is not a reader or valid buffer
                         * @throws {$protobuf.util.ProtocolError} If required fields are missing
                         */
                        static decodeDelimited(reader: ($protobuf.Reader|Uint8Array)): zlink.experiment.service.v1.RelocationObjectIdentity.Case1 & zlink.experiment.service.v1.RelocationObjectIdentity.Case1.$Shape;

                        /**
                         * Verifies a Case1 message.
                         * @param message Plain object to verify
                         * @returns `null` if valid, otherwise the reason why it is not
                         */
                        static verify(message: { [k: string]: any }): (string|null);

                        /**
                         * Creates a Case1 message from a plain object. Also converts values to their respective internal types.
                         * @param object Plain object
                         * @returns Case1
                         */
                        static fromObject(object: { [k: string]: any }): zlink.experiment.service.v1.RelocationObjectIdentity.Case1;

                        /**
                         * Creates a plain object from a Case1 message. Also converts values to other types if specified.
                         * @param message Case1
                         * @param [options] Conversion options
                         * @returns Plain object
                         */
                        static toObject(message: zlink.experiment.service.v1.RelocationObjectIdentity.Case1, options?: $protobuf.IConversionOptions): { [k: string]: any };

                        /**
                         * Converts this Case1 to JSON.
                         * @returns JSON object
                         */
                        toJSON(): { [k: string]: any };

                        /**
                         * Gets the type url for Case1
                         * @param [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                         * @returns The type url
                         */
                        static getTypeUrl(prefix?: string): string;
                    }

                    namespace Case1 {

                        /** Properties of a Case1. */
                        interface $Properties {

                            /** Case1 actorId */
                            actorId?: (string|null);

                            /** Case1 actorObjectGeneration */
                            actorObjectGeneration?: (number|Long|null);

                            /** Case1 expectedAuthorityOwnerGeneration */
                            expectedAuthorityOwnerGeneration?: (number|Long|null);

                            /** Unknown fields preserved while decoding when enabled */
                            $unknowns?: Uint8Array[];
                        }

                        /** Shape of a Case1. */
                        type $Shape = zlink.experiment.service.v1.RelocationObjectIdentity.Case1.$Properties;
                    }

                    /**
                     * Properties of a Case2.
                     * @deprecated Use zlink.experiment.service.v1.RelocationObjectIdentity.Case2.$Properties instead.
                     */
                    interface ICase2 extends zlink.experiment.service.v1.RelocationObjectIdentity.Case2.$Properties {
                    }

                    /** Represents a Case2. */
                    class Case2 {

                        /**
                         * Constructs a new Case2.
                         * @param [properties] Properties to set
                         */
                        constructor(properties?: zlink.experiment.service.v1.RelocationObjectIdentity.Case2.$Properties);

                        /** Unknown fields preserved while decoding when enabled */
                        $unknowns?: Uint8Array[];

                        /** Case2 spot. */
                        spot?: (zlink.experiment.service.v1.SpotRef.$Properties|null);

                        /** Case2 expectedAuthorityOwnerGeneration. */
                        expectedAuthorityOwnerGeneration: (number|Long);

                        /**
                         * Creates a new Case2 instance using the specified properties.
                         * @param [properties] Properties to set
                         * @returns Case2 instance
                         */
                        static create(properties: zlink.experiment.service.v1.RelocationObjectIdentity.Case2.$Shape): zlink.experiment.service.v1.RelocationObjectIdentity.Case2 & zlink.experiment.service.v1.RelocationObjectIdentity.Case2.$Shape;
                        static create(properties?: zlink.experiment.service.v1.RelocationObjectIdentity.Case2.$Properties): zlink.experiment.service.v1.RelocationObjectIdentity.Case2;

                        /**
                         * Encodes the specified Case2 message. Does not implicitly {@link zlink.experiment.service.v1.RelocationObjectIdentity.Case2.verify|verify} messages.
                         * @param message Case2 message or plain object to encode
                         * @param [writer] Writer to encode to
                         * @returns Writer
                         */
                        static encode(message: zlink.experiment.service.v1.RelocationObjectIdentity.Case2.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                        /**
                         * Encodes the specified Case2 message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.RelocationObjectIdentity.Case2.verify|verify} messages.
                         * @param message Case2 message or plain object to encode
                         * @param [writer] Writer to encode to
                         * @returns Writer
                         */
                        static encodeDelimited(message: zlink.experiment.service.v1.RelocationObjectIdentity.Case2.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                        /**
                         * Decodes a Case2 message from the specified reader or buffer.
                         * @param reader Reader or buffer to decode from
                         * @param [length] Message length if known beforehand
                         * @returns {zlink.experiment.service.v1.RelocationObjectIdentity.Case2 & zlink.experiment.service.v1.RelocationObjectIdentity.Case2.$Shape} Case2
                         * @throws {Error} If the payload is not a reader or valid buffer
                         * @throws {$protobuf.util.ProtocolError} If required fields are missing
                         */
                        static decode(reader: ($protobuf.Reader|Uint8Array), length?: number): zlink.experiment.service.v1.RelocationObjectIdentity.Case2 & zlink.experiment.service.v1.RelocationObjectIdentity.Case2.$Shape;

                        /**
                         * Decodes a Case2 message from the specified reader or buffer, length delimited.
                         * @param reader Reader or buffer to decode from
                         * @returns {zlink.experiment.service.v1.RelocationObjectIdentity.Case2 & zlink.experiment.service.v1.RelocationObjectIdentity.Case2.$Shape} Case2
                         * @throws {Error} If the payload is not a reader or valid buffer
                         * @throws {$protobuf.util.ProtocolError} If required fields are missing
                         */
                        static decodeDelimited(reader: ($protobuf.Reader|Uint8Array)): zlink.experiment.service.v1.RelocationObjectIdentity.Case2 & zlink.experiment.service.v1.RelocationObjectIdentity.Case2.$Shape;

                        /**
                         * Verifies a Case2 message.
                         * @param message Plain object to verify
                         * @returns `null` if valid, otherwise the reason why it is not
                         */
                        static verify(message: { [k: string]: any }): (string|null);

                        /**
                         * Creates a Case2 message from a plain object. Also converts values to their respective internal types.
                         * @param object Plain object
                         * @returns Case2
                         */
                        static fromObject(object: { [k: string]: any }): zlink.experiment.service.v1.RelocationObjectIdentity.Case2;

                        /**
                         * Creates a plain object from a Case2 message. Also converts values to other types if specified.
                         * @param message Case2
                         * @param [options] Conversion options
                         * @returns Plain object
                         */
                        static toObject(message: zlink.experiment.service.v1.RelocationObjectIdentity.Case2, options?: $protobuf.IConversionOptions): { [k: string]: any };

                        /**
                         * Converts this Case2 to JSON.
                         * @returns JSON object
                         */
                        toJSON(): { [k: string]: any };

                        /**
                         * Gets the type url for Case2
                         * @param [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                         * @returns The type url
                         */
                        static getTypeUrl(prefix?: string): string;
                    }

                    namespace Case2 {

                        /** Properties of a Case2. */
                        interface $Properties {

                            /** Case2 spot */
                            spot?: (zlink.experiment.service.v1.SpotRef.$Properties|null);

                            /** Case2 expectedAuthorityOwnerGeneration */
                            expectedAuthorityOwnerGeneration?: (number|Long|null);

                            /** Unknown fields preserved while decoding when enabled */
                            $unknowns?: Uint8Array[];
                        }

                        /** Shape of a Case2. */
                        type $Shape = zlink.experiment.service.v1.RelocationObjectIdentity.Case2.$Properties;
                    }

                    /**
                     * Properties of a Case3.
                     * @deprecated Use zlink.experiment.service.v1.RelocationObjectIdentity.Case3.$Properties instead.
                     */
                    interface ICase3 extends zlink.experiment.service.v1.RelocationObjectIdentity.Case3.$Properties {
                    }

                    /** Represents a Case3. */
                    class Case3 {

                        /**
                         * Constructs a new Case3.
                         * @param [properties] Properties to set
                         */
                        constructor(properties?: zlink.experiment.service.v1.RelocationObjectIdentity.Case3.$Properties);

                        /** Unknown fields preserved while decoding when enabled */
                        $unknowns?: Uint8Array[];

                        /** Case3 instanceType. */
                        instanceType: string;

                        /** Case3 spotId. */
                        spotId: string;

                        /** Case3 objectGeneration. */
                        objectGeneration: (number|Long);

                        /**
                         * Creates a new Case3 instance using the specified properties.
                         * @param [properties] Properties to set
                         * @returns Case3 instance
                         */
                        static create(properties: zlink.experiment.service.v1.RelocationObjectIdentity.Case3.$Shape): zlink.experiment.service.v1.RelocationObjectIdentity.Case3 & zlink.experiment.service.v1.RelocationObjectIdentity.Case3.$Shape;
                        static create(properties?: zlink.experiment.service.v1.RelocationObjectIdentity.Case3.$Properties): zlink.experiment.service.v1.RelocationObjectIdentity.Case3;

                        /**
                         * Encodes the specified Case3 message. Does not implicitly {@link zlink.experiment.service.v1.RelocationObjectIdentity.Case3.verify|verify} messages.
                         * @param message Case3 message or plain object to encode
                         * @param [writer] Writer to encode to
                         * @returns Writer
                         */
                        static encode(message: zlink.experiment.service.v1.RelocationObjectIdentity.Case3.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                        /**
                         * Encodes the specified Case3 message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.RelocationObjectIdentity.Case3.verify|verify} messages.
                         * @param message Case3 message or plain object to encode
                         * @param [writer] Writer to encode to
                         * @returns Writer
                         */
                        static encodeDelimited(message: zlink.experiment.service.v1.RelocationObjectIdentity.Case3.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                        /**
                         * Decodes a Case3 message from the specified reader or buffer.
                         * @param reader Reader or buffer to decode from
                         * @param [length] Message length if known beforehand
                         * @returns {zlink.experiment.service.v1.RelocationObjectIdentity.Case3 & zlink.experiment.service.v1.RelocationObjectIdentity.Case3.$Shape} Case3
                         * @throws {Error} If the payload is not a reader or valid buffer
                         * @throws {$protobuf.util.ProtocolError} If required fields are missing
                         */
                        static decode(reader: ($protobuf.Reader|Uint8Array), length?: number): zlink.experiment.service.v1.RelocationObjectIdentity.Case3 & zlink.experiment.service.v1.RelocationObjectIdentity.Case3.$Shape;

                        /**
                         * Decodes a Case3 message from the specified reader or buffer, length delimited.
                         * @param reader Reader or buffer to decode from
                         * @returns {zlink.experiment.service.v1.RelocationObjectIdentity.Case3 & zlink.experiment.service.v1.RelocationObjectIdentity.Case3.$Shape} Case3
                         * @throws {Error} If the payload is not a reader or valid buffer
                         * @throws {$protobuf.util.ProtocolError} If required fields are missing
                         */
                        static decodeDelimited(reader: ($protobuf.Reader|Uint8Array)): zlink.experiment.service.v1.RelocationObjectIdentity.Case3 & zlink.experiment.service.v1.RelocationObjectIdentity.Case3.$Shape;

                        /**
                         * Verifies a Case3 message.
                         * @param message Plain object to verify
                         * @returns `null` if valid, otherwise the reason why it is not
                         */
                        static verify(message: { [k: string]: any }): (string|null);

                        /**
                         * Creates a Case3 message from a plain object. Also converts values to their respective internal types.
                         * @param object Plain object
                         * @returns Case3
                         */
                        static fromObject(object: { [k: string]: any }): zlink.experiment.service.v1.RelocationObjectIdentity.Case3;

                        /**
                         * Creates a plain object from a Case3 message. Also converts values to other types if specified.
                         * @param message Case3
                         * @param [options] Conversion options
                         * @returns Plain object
                         */
                        static toObject(message: zlink.experiment.service.v1.RelocationObjectIdentity.Case3, options?: $protobuf.IConversionOptions): { [k: string]: any };

                        /**
                         * Converts this Case3 to JSON.
                         * @returns JSON object
                         */
                        toJSON(): { [k: string]: any };

                        /**
                         * Gets the type url for Case3
                         * @param [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                         * @returns The type url
                         */
                        static getTypeUrl(prefix?: string): string;
                    }

                    namespace Case3 {

                        /** Properties of a Case3. */
                        interface $Properties {

                            /** Case3 instanceType */
                            instanceType?: (string|null);

                            /** Case3 spotId */
                            spotId?: (string|null);

                            /** Case3 objectGeneration */
                            objectGeneration?: (number|Long|null);

                            /** Unknown fields preserved while decoding when enabled */
                            $unknowns?: Uint8Array[];
                        }

                        /** Shape of a Case3. */
                        type $Shape = zlink.experiment.service.v1.RelocationObjectIdentity.Case3.$Properties;
                    }
                }

                /**
                 * Properties of a RelocationPrepare.
                 * @deprecated Use zlink.experiment.service.v1.RelocationPrepare.$Properties instead.
                 */
                interface IRelocationPrepare extends zlink.experiment.service.v1.RelocationPrepare.$Properties {
                }

                /** Represents a RelocationPrepare. */
                class RelocationPrepare {

                    /**
                     * Constructs a new RelocationPrepare.
                     * @param [properties] Properties to set
                     */
                    constructor(properties?: zlink.experiment.service.v1.RelocationPrepare.$Properties);

                    /** Unknown fields preserved while decoding when enabled */
                    $unknowns?: Uint8Array[];

                    /** RelocationPrepare relocation. */
                    relocation?: (zlink.experiment.service.v1.RelocationId.$Properties|null);

                    /** RelocationPrepare targetAttemptGeneration. */
                    targetAttemptGeneration: (number|Long);

                    /** RelocationPrepare coordinator. */
                    coordinator?: (zlink.experiment.service.v1.RelocationCoordinatorFence.$Properties|null);

                    /** RelocationPrepare target. */
                    target?: (zlink.experiment.service.v1.RelocationTargetFence.$Properties|null);

                    /** RelocationPrepare initiatorRole. */
                    initiatorRole: zlink.experiment.service.v1.RelocationRole;

                    /** RelocationPrepare object. */
                    object?: (zlink.experiment.service.v1.RelocationObjectIdentity.$Properties|null);

                    /** RelocationPrepare sourceNodeRid. */
                    sourceNodeRid: Uint8Array;

                    /** RelocationPrepare sourceNodeGeneration. */
                    sourceNodeGeneration: (number|Long);

                    /** RelocationPrepare payloadTotalLength. */
                    payloadTotalLength?: (number|Long|null);

                    /** RelocationPrepare payloadChunkCount. */
                    payloadChunkCount?: (number|null);

                    /** RelocationPrepare payloadChecksumCrc32c. */
                    payloadChecksumCrc32c?: (number|null);

                    /** RelocationPrepare applicationVersion. */
                    applicationVersion?: (number|Long|null);

                    /** RelocationPrepare deadlineUnixMs. */
                    deadlineUnixMs: (number|Long);

                    /**
                     * Creates a new RelocationPrepare instance using the specified properties.
                     * @param [properties] Properties to set
                     * @returns RelocationPrepare instance
                     */
                    static create(properties: zlink.experiment.service.v1.RelocationPrepare.$Shape): zlink.experiment.service.v1.RelocationPrepare & zlink.experiment.service.v1.RelocationPrepare.$Shape;
                    static create(properties?: zlink.experiment.service.v1.RelocationPrepare.$Properties): zlink.experiment.service.v1.RelocationPrepare;

                    /**
                     * Encodes the specified RelocationPrepare message. Does not implicitly {@link zlink.experiment.service.v1.RelocationPrepare.verify|verify} messages.
                     * @param message RelocationPrepare message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encode(message: zlink.experiment.service.v1.RelocationPrepare.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Encodes the specified RelocationPrepare message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.RelocationPrepare.verify|verify} messages.
                     * @param message RelocationPrepare message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encodeDelimited(message: zlink.experiment.service.v1.RelocationPrepare.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Decodes a RelocationPrepare message from the specified reader or buffer.
                     * @param reader Reader or buffer to decode from
                     * @param [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.RelocationPrepare & zlink.experiment.service.v1.RelocationPrepare.$Shape} RelocationPrepare
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decode(reader: ($protobuf.Reader|Uint8Array), length?: number): zlink.experiment.service.v1.RelocationPrepare & zlink.experiment.service.v1.RelocationPrepare.$Shape;

                    /**
                     * Decodes a RelocationPrepare message from the specified reader or buffer, length delimited.
                     * @param reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.RelocationPrepare & zlink.experiment.service.v1.RelocationPrepare.$Shape} RelocationPrepare
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decodeDelimited(reader: ($protobuf.Reader|Uint8Array)): zlink.experiment.service.v1.RelocationPrepare & zlink.experiment.service.v1.RelocationPrepare.$Shape;

                    /**
                     * Verifies a RelocationPrepare message.
                     * @param message Plain object to verify
                     * @returns `null` if valid, otherwise the reason why it is not
                     */
                    static verify(message: { [k: string]: any }): (string|null);

                    /**
                     * Creates a RelocationPrepare message from a plain object. Also converts values to their respective internal types.
                     * @param object Plain object
                     * @returns RelocationPrepare
                     */
                    static fromObject(object: { [k: string]: any }): zlink.experiment.service.v1.RelocationPrepare;

                    /**
                     * Creates a plain object from a RelocationPrepare message. Also converts values to other types if specified.
                     * @param message RelocationPrepare
                     * @param [options] Conversion options
                     * @returns Plain object
                     */
                    static toObject(message: zlink.experiment.service.v1.RelocationPrepare, options?: $protobuf.IConversionOptions): { [k: string]: any };

                    /**
                     * Converts this RelocationPrepare to JSON.
                     * @returns JSON object
                     */
                    toJSON(): { [k: string]: any };

                    /**
                     * Gets the type url for RelocationPrepare
                     * @param [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns The type url
                     */
                    static getTypeUrl(prefix?: string): string;
                }

                namespace RelocationPrepare {

                    /** Properties of a RelocationPrepare. */
                    interface $Properties {

                        /** RelocationPrepare relocation */
                        relocation?: (zlink.experiment.service.v1.RelocationId.$Properties|null);

                        /** RelocationPrepare targetAttemptGeneration */
                        targetAttemptGeneration?: (number|Long|null);

                        /** RelocationPrepare coordinator */
                        coordinator?: (zlink.experiment.service.v1.RelocationCoordinatorFence.$Properties|null);

                        /** RelocationPrepare target */
                        target?: (zlink.experiment.service.v1.RelocationTargetFence.$Properties|null);

                        /** RelocationPrepare initiatorRole */
                        initiatorRole?: (zlink.experiment.service.v1.RelocationRole|null);

                        /** RelocationPrepare object */
                        object?: (zlink.experiment.service.v1.RelocationObjectIdentity.$Properties|null);

                        /** RelocationPrepare sourceNodeRid */
                        sourceNodeRid?: (Uint8Array|null);

                        /** RelocationPrepare sourceNodeGeneration */
                        sourceNodeGeneration?: (number|Long|null);

                        /** RelocationPrepare payloadTotalLength */
                        payloadTotalLength?: (number|Long|null);

                        /** RelocationPrepare payloadChunkCount */
                        payloadChunkCount?: (number|null);

                        /** RelocationPrepare payloadChecksumCrc32c */
                        payloadChecksumCrc32c?: (number|null);

                        /** RelocationPrepare applicationVersion */
                        applicationVersion?: (number|Long|null);

                        /** RelocationPrepare deadlineUnixMs */
                        deadlineUnixMs?: (number|Long|null);

                        /** Unknown fields preserved while decoding when enabled */
                        $unknowns?: Uint8Array[];
                    }

                    /** Shape of a RelocationPrepare. */
                    type $Shape = {
                      relocation?: zlink.experiment.service.v1.RelocationId.$Shape|null;
                      targetAttemptGeneration?: number|Long|null;
                      coordinator?: zlink.experiment.service.v1.RelocationCoordinatorFence.$Shape|null;
                      target?: zlink.experiment.service.v1.RelocationTargetFence.$Shape|null;
                      initiatorRole?: zlink.experiment.service.v1.RelocationRole|null;
                      object?: zlink.experiment.service.v1.RelocationObjectIdentity.$Shape|null;
                      sourceNodeRid?: Uint8Array|null;
                      sourceNodeGeneration?: number|Long|null;
                      payloadTotalLength?: number|Long|null;
                      payloadChunkCount?: number|null;
                      payloadChecksumCrc32c?: number|null;
                      applicationVersion?: number|Long|null;
                      deadlineUnixMs?: number|Long|null;
                      $unknowns?: Uint8Array[];
                    };
                }

                /**
                 * Properties of a Hello.
                 * @deprecated Use zlink.experiment.service.v1.Hello.$Properties instead.
                 */
                interface IHello extends zlink.experiment.service.v1.Hello.$Properties {
                }

                /** Represents a Hello. */
                class Hello {

                    /**
                     * Constructs a new Hello.
                     * @param [properties] Properties to set
                     */
                    constructor(properties?: zlink.experiment.service.v1.Hello.$Properties);

                    /** Unknown fields preserved while decoding when enabled */
                    $unknowns?: Uint8Array[];

                    /** Hello routeMesh. */
                    routeMesh?: (zlink.experiment.service.v1.RouteMeshAdmission.$Properties|null);

                    /** Hello clientServer. */
                    clientServer?: (zlink.experiment.service.v1.ClientServerAdmission.$Properties|null);

                    /** Hello admission. */
                    admission?: ("routeMesh"|"clientServer");

                    /**
                     * Creates a new Hello instance using the specified properties.
                     * @param [properties] Properties to set
                     * @returns Hello instance
                     */
                    static create(properties: zlink.experiment.service.v1.Hello.$Shape): zlink.experiment.service.v1.Hello & zlink.experiment.service.v1.Hello.$Shape;
                    static create(properties?: zlink.experiment.service.v1.Hello.$Properties): zlink.experiment.service.v1.Hello;

                    /**
                     * Encodes the specified Hello message. Does not implicitly {@link zlink.experiment.service.v1.Hello.verify|verify} messages.
                     * @param message Hello message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encode(message: zlink.experiment.service.v1.Hello.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Encodes the specified Hello message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.Hello.verify|verify} messages.
                     * @param message Hello message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encodeDelimited(message: zlink.experiment.service.v1.Hello.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Decodes a Hello message from the specified reader or buffer.
                     * @param reader Reader or buffer to decode from
                     * @param [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.Hello & zlink.experiment.service.v1.Hello.$Shape} Hello
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decode(reader: ($protobuf.Reader|Uint8Array), length?: number): zlink.experiment.service.v1.Hello & zlink.experiment.service.v1.Hello.$Shape;

                    /**
                     * Decodes a Hello message from the specified reader or buffer, length delimited.
                     * @param reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.Hello & zlink.experiment.service.v1.Hello.$Shape} Hello
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decodeDelimited(reader: ($protobuf.Reader|Uint8Array)): zlink.experiment.service.v1.Hello & zlink.experiment.service.v1.Hello.$Shape;

                    /**
                     * Verifies a Hello message.
                     * @param message Plain object to verify
                     * @returns `null` if valid, otherwise the reason why it is not
                     */
                    static verify(message: { [k: string]: any }): (string|null);

                    /**
                     * Creates a Hello message from a plain object. Also converts values to their respective internal types.
                     * @param object Plain object
                     * @returns Hello
                     */
                    static fromObject(object: { [k: string]: any }): zlink.experiment.service.v1.Hello;

                    /**
                     * Creates a plain object from a Hello message. Also converts values to other types if specified.
                     * @param message Hello
                     * @param [options] Conversion options
                     * @returns Plain object
                     */
                    static toObject(message: zlink.experiment.service.v1.Hello, options?: $protobuf.IConversionOptions): { [k: string]: any };

                    /**
                     * Converts this Hello to JSON.
                     * @returns JSON object
                     */
                    toJSON(): { [k: string]: any };

                    /**
                     * Gets the type url for Hello
                     * @param [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns The type url
                     */
                    static getTypeUrl(prefix?: string): string;
                }

                namespace Hello {

                    /** Properties of a Hello. */
                    interface $Properties {

                        /** Hello routeMesh */
                        routeMesh?: (zlink.experiment.service.v1.RouteMeshAdmission.$Properties|null);

                        /** Hello clientServer */
                        clientServer?: (zlink.experiment.service.v1.ClientServerAdmission.$Properties|null);

                        /** Hello admission */
                        admission?: ("routeMesh"|"clientServer");

                        /** Unknown fields preserved while decoding when enabled */
                        $unknowns?: Uint8Array[];
                    }

                    /** Narrowed shape of a Hello. */
                    type $Shape = {
                      routeMesh?: zlink.experiment.service.v1.RouteMeshAdmission.$Shape|null;
                      clientServer?: zlink.experiment.service.v1.ClientServerAdmission.$Shape|null;
                      $unknowns?: Uint8Array[];
                    } & (
                      ({ admission?: undefined; routeMesh?: null; clientServer?: null }|{ admission?: "routeMesh"; routeMesh: zlink.experiment.service.v1.RouteMeshAdmission.$Shape; clientServer?: null }|{ admission?: "clientServer"; routeMesh?: null; clientServer: zlink.experiment.service.v1.ClientServerAdmission.$Shape })
                    );
                }

                /**
                 * Properties of a RouteMeshAdmission.
                 * @deprecated Use zlink.experiment.service.v1.RouteMeshAdmission.$Properties instead.
                 */
                interface IRouteMeshAdmission extends zlink.experiment.service.v1.RouteMeshAdmission.$Properties {
                }

                /** Represents a RouteMeshAdmission. */
                class RouteMeshAdmission {

                    /**
                     * Constructs a new RouteMeshAdmission.
                     * @param [properties] Properties to set
                     */
                    constructor(properties?: zlink.experiment.service.v1.RouteMeshAdmission.$Properties);

                    /** Unknown fields preserved while decoding when enabled */
                    $unknowns?: Uint8Array[];

                    /** RouteMeshAdmission meshName. */
                    meshName: string;

                    /** RouteMeshAdmission securityIdentity. */
                    securityIdentity: string;

                    /** RouteMeshAdmission lifecycleGeneration. */
                    lifecycleGeneration: (number|Long);

                    /** RouteMeshAdmission descriptorRevision. */
                    descriptorRevision: (number|Long);

                    /** RouteMeshAdmission advertisedEndpoint. */
                    advertisedEndpoint: string;

                    /** RouteMeshAdmission channels. */
                    channels: zlink.experiment.service.v1.ChannelEntry.$Properties[];

                    /** RouteMeshAdmission extension. */
                    extension?: (zlink.experiment.service.v1.DescriptorExtension.$Properties|null);

                    /**
                     * Creates a new RouteMeshAdmission instance using the specified properties.
                     * @param [properties] Properties to set
                     * @returns RouteMeshAdmission instance
                     */
                    static create(properties: zlink.experiment.service.v1.RouteMeshAdmission.$Shape): zlink.experiment.service.v1.RouteMeshAdmission & zlink.experiment.service.v1.RouteMeshAdmission.$Shape;
                    static create(properties?: zlink.experiment.service.v1.RouteMeshAdmission.$Properties): zlink.experiment.service.v1.RouteMeshAdmission;

                    /**
                     * Encodes the specified RouteMeshAdmission message. Does not implicitly {@link zlink.experiment.service.v1.RouteMeshAdmission.verify|verify} messages.
                     * @param message RouteMeshAdmission message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encode(message: zlink.experiment.service.v1.RouteMeshAdmission.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Encodes the specified RouteMeshAdmission message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.RouteMeshAdmission.verify|verify} messages.
                     * @param message RouteMeshAdmission message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encodeDelimited(message: zlink.experiment.service.v1.RouteMeshAdmission.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Decodes a RouteMeshAdmission message from the specified reader or buffer.
                     * @param reader Reader or buffer to decode from
                     * @param [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.RouteMeshAdmission & zlink.experiment.service.v1.RouteMeshAdmission.$Shape} RouteMeshAdmission
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decode(reader: ($protobuf.Reader|Uint8Array), length?: number): zlink.experiment.service.v1.RouteMeshAdmission & zlink.experiment.service.v1.RouteMeshAdmission.$Shape;

                    /**
                     * Decodes a RouteMeshAdmission message from the specified reader or buffer, length delimited.
                     * @param reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.RouteMeshAdmission & zlink.experiment.service.v1.RouteMeshAdmission.$Shape} RouteMeshAdmission
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decodeDelimited(reader: ($protobuf.Reader|Uint8Array)): zlink.experiment.service.v1.RouteMeshAdmission & zlink.experiment.service.v1.RouteMeshAdmission.$Shape;

                    /**
                     * Verifies a RouteMeshAdmission message.
                     * @param message Plain object to verify
                     * @returns `null` if valid, otherwise the reason why it is not
                     */
                    static verify(message: { [k: string]: any }): (string|null);

                    /**
                     * Creates a RouteMeshAdmission message from a plain object. Also converts values to their respective internal types.
                     * @param object Plain object
                     * @returns RouteMeshAdmission
                     */
                    static fromObject(object: { [k: string]: any }): zlink.experiment.service.v1.RouteMeshAdmission;

                    /**
                     * Creates a plain object from a RouteMeshAdmission message. Also converts values to other types if specified.
                     * @param message RouteMeshAdmission
                     * @param [options] Conversion options
                     * @returns Plain object
                     */
                    static toObject(message: zlink.experiment.service.v1.RouteMeshAdmission, options?: $protobuf.IConversionOptions): { [k: string]: any };

                    /**
                     * Converts this RouteMeshAdmission to JSON.
                     * @returns JSON object
                     */
                    toJSON(): { [k: string]: any };

                    /**
                     * Gets the type url for RouteMeshAdmission
                     * @param [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns The type url
                     */
                    static getTypeUrl(prefix?: string): string;
                }

                namespace RouteMeshAdmission {

                    /** Properties of a RouteMeshAdmission. */
                    interface $Properties {

                        /** RouteMeshAdmission meshName */
                        meshName?: (string|null);

                        /** RouteMeshAdmission securityIdentity */
                        securityIdentity?: (string|null);

                        /** RouteMeshAdmission lifecycleGeneration */
                        lifecycleGeneration?: (number|Long|null);

                        /** RouteMeshAdmission descriptorRevision */
                        descriptorRevision?: (number|Long|null);

                        /** RouteMeshAdmission advertisedEndpoint */
                        advertisedEndpoint?: (string|null);

                        /** RouteMeshAdmission channels */
                        channels?: (zlink.experiment.service.v1.ChannelEntry.$Properties[]|null);

                        /** RouteMeshAdmission extension */
                        extension?: (zlink.experiment.service.v1.DescriptorExtension.$Properties|null);

                        /** Unknown fields preserved while decoding when enabled */
                        $unknowns?: Uint8Array[];
                    }

                    /** Shape of a RouteMeshAdmission. */
                    type $Shape = zlink.experiment.service.v1.RouteMeshAdmission.$Properties;
                }

                /**
                 * Properties of a ClientServerAdmission.
                 * @deprecated Use zlink.experiment.service.v1.ClientServerAdmission.$Properties instead.
                 */
                interface IClientServerAdmission extends zlink.experiment.service.v1.ClientServerAdmission.$Properties {
                }

                /** Represents a ClientServerAdmission. */
                class ClientServerAdmission {

                    /**
                     * Constructs a new ClientServerAdmission.
                     * @param [properties] Properties to set
                     */
                    constructor(properties?: zlink.experiment.service.v1.ClientServerAdmission.$Properties);

                    /** Unknown fields preserved while decoding when enabled */
                    $unknowns?: Uint8Array[];

                    /** ClientServerAdmission client. */
                    client?: (zlink.experiment.service.v1.ClientAdmission.$Properties|null);

                    /** ClientServerAdmission server. */
                    server?: (zlink.experiment.service.v1.ServerAdmission.$Properties|null);

                    /** ClientServerAdmission role. */
                    role?: ("client"|"server");

                    /**
                     * Creates a new ClientServerAdmission instance using the specified properties.
                     * @param [properties] Properties to set
                     * @returns ClientServerAdmission instance
                     */
                    static create(properties: zlink.experiment.service.v1.ClientServerAdmission.$Shape): zlink.experiment.service.v1.ClientServerAdmission & zlink.experiment.service.v1.ClientServerAdmission.$Shape;
                    static create(properties?: zlink.experiment.service.v1.ClientServerAdmission.$Properties): zlink.experiment.service.v1.ClientServerAdmission;

                    /**
                     * Encodes the specified ClientServerAdmission message. Does not implicitly {@link zlink.experiment.service.v1.ClientServerAdmission.verify|verify} messages.
                     * @param message ClientServerAdmission message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encode(message: zlink.experiment.service.v1.ClientServerAdmission.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Encodes the specified ClientServerAdmission message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.ClientServerAdmission.verify|verify} messages.
                     * @param message ClientServerAdmission message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encodeDelimited(message: zlink.experiment.service.v1.ClientServerAdmission.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Decodes a ClientServerAdmission message from the specified reader or buffer.
                     * @param reader Reader or buffer to decode from
                     * @param [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.ClientServerAdmission & zlink.experiment.service.v1.ClientServerAdmission.$Shape} ClientServerAdmission
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decode(reader: ($protobuf.Reader|Uint8Array), length?: number): zlink.experiment.service.v1.ClientServerAdmission & zlink.experiment.service.v1.ClientServerAdmission.$Shape;

                    /**
                     * Decodes a ClientServerAdmission message from the specified reader or buffer, length delimited.
                     * @param reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.ClientServerAdmission & zlink.experiment.service.v1.ClientServerAdmission.$Shape} ClientServerAdmission
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decodeDelimited(reader: ($protobuf.Reader|Uint8Array)): zlink.experiment.service.v1.ClientServerAdmission & zlink.experiment.service.v1.ClientServerAdmission.$Shape;

                    /**
                     * Verifies a ClientServerAdmission message.
                     * @param message Plain object to verify
                     * @returns `null` if valid, otherwise the reason why it is not
                     */
                    static verify(message: { [k: string]: any }): (string|null);

                    /**
                     * Creates a ClientServerAdmission message from a plain object. Also converts values to their respective internal types.
                     * @param object Plain object
                     * @returns ClientServerAdmission
                     */
                    static fromObject(object: { [k: string]: any }): zlink.experiment.service.v1.ClientServerAdmission;

                    /**
                     * Creates a plain object from a ClientServerAdmission message. Also converts values to other types if specified.
                     * @param message ClientServerAdmission
                     * @param [options] Conversion options
                     * @returns Plain object
                     */
                    static toObject(message: zlink.experiment.service.v1.ClientServerAdmission, options?: $protobuf.IConversionOptions): { [k: string]: any };

                    /**
                     * Converts this ClientServerAdmission to JSON.
                     * @returns JSON object
                     */
                    toJSON(): { [k: string]: any };

                    /**
                     * Gets the type url for ClientServerAdmission
                     * @param [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns The type url
                     */
                    static getTypeUrl(prefix?: string): string;
                }

                namespace ClientServerAdmission {

                    /** Properties of a ClientServerAdmission. */
                    interface $Properties {

                        /** ClientServerAdmission client */
                        client?: (zlink.experiment.service.v1.ClientAdmission.$Properties|null);

                        /** ClientServerAdmission server */
                        server?: (zlink.experiment.service.v1.ServerAdmission.$Properties|null);

                        /** ClientServerAdmission role */
                        role?: ("client"|"server");

                        /** Unknown fields preserved while decoding when enabled */
                        $unknowns?: Uint8Array[];
                    }

                    /** Narrowed shape of a ClientServerAdmission. */
                    type $Shape = {
                      client?: zlink.experiment.service.v1.ClientAdmission.$Shape|null;
                      server?: zlink.experiment.service.v1.ServerAdmission.$Shape|null;
                      $unknowns?: Uint8Array[];
                    } & (
                      ({ role?: undefined; client?: null; server?: null }|{ role?: "client"; client: zlink.experiment.service.v1.ClientAdmission.$Shape; server?: null }|{ role?: "server"; client?: null; server: zlink.experiment.service.v1.ServerAdmission.$Shape })
                    );
                }

                /**
                 * Properties of a ClientAdmission.
                 * @deprecated Use zlink.experiment.service.v1.ClientAdmission.$Properties instead.
                 */
                interface IClientAdmission extends zlink.experiment.service.v1.ClientAdmission.$Properties {
                }

                /** Represents a ClientAdmission. */
                class ClientAdmission {

                    /**
                     * Constructs a new ClientAdmission.
                     * @param [properties] Properties to set
                     */
                    constructor(properties?: zlink.experiment.service.v1.ClientAdmission.$Properties);

                    /** Unknown fields preserved while decoding when enabled */
                    $unknowns?: Uint8Array[];

                    /** ClientAdmission channelName. */
                    channelName: string;

                    /** ClientAdmission securityIdentity. */
                    securityIdentity: string;

                    /** ClientAdmission normalizedEffectiveMaxMessageBytes. */
                    normalizedEffectiveMaxMessageBytes: number;

                    /**
                     * Creates a new ClientAdmission instance using the specified properties.
                     * @param [properties] Properties to set
                     * @returns ClientAdmission instance
                     */
                    static create(properties: zlink.experiment.service.v1.ClientAdmission.$Shape): zlink.experiment.service.v1.ClientAdmission & zlink.experiment.service.v1.ClientAdmission.$Shape;
                    static create(properties?: zlink.experiment.service.v1.ClientAdmission.$Properties): zlink.experiment.service.v1.ClientAdmission;

                    /**
                     * Encodes the specified ClientAdmission message. Does not implicitly {@link zlink.experiment.service.v1.ClientAdmission.verify|verify} messages.
                     * @param message ClientAdmission message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encode(message: zlink.experiment.service.v1.ClientAdmission.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Encodes the specified ClientAdmission message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.ClientAdmission.verify|verify} messages.
                     * @param message ClientAdmission message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encodeDelimited(message: zlink.experiment.service.v1.ClientAdmission.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Decodes a ClientAdmission message from the specified reader or buffer.
                     * @param reader Reader or buffer to decode from
                     * @param [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.ClientAdmission & zlink.experiment.service.v1.ClientAdmission.$Shape} ClientAdmission
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decode(reader: ($protobuf.Reader|Uint8Array), length?: number): zlink.experiment.service.v1.ClientAdmission & zlink.experiment.service.v1.ClientAdmission.$Shape;

                    /**
                     * Decodes a ClientAdmission message from the specified reader or buffer, length delimited.
                     * @param reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.ClientAdmission & zlink.experiment.service.v1.ClientAdmission.$Shape} ClientAdmission
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decodeDelimited(reader: ($protobuf.Reader|Uint8Array)): zlink.experiment.service.v1.ClientAdmission & zlink.experiment.service.v1.ClientAdmission.$Shape;

                    /**
                     * Verifies a ClientAdmission message.
                     * @param message Plain object to verify
                     * @returns `null` if valid, otherwise the reason why it is not
                     */
                    static verify(message: { [k: string]: any }): (string|null);

                    /**
                     * Creates a ClientAdmission message from a plain object. Also converts values to their respective internal types.
                     * @param object Plain object
                     * @returns ClientAdmission
                     */
                    static fromObject(object: { [k: string]: any }): zlink.experiment.service.v1.ClientAdmission;

                    /**
                     * Creates a plain object from a ClientAdmission message. Also converts values to other types if specified.
                     * @param message ClientAdmission
                     * @param [options] Conversion options
                     * @returns Plain object
                     */
                    static toObject(message: zlink.experiment.service.v1.ClientAdmission, options?: $protobuf.IConversionOptions): { [k: string]: any };

                    /**
                     * Converts this ClientAdmission to JSON.
                     * @returns JSON object
                     */
                    toJSON(): { [k: string]: any };

                    /**
                     * Gets the type url for ClientAdmission
                     * @param [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns The type url
                     */
                    static getTypeUrl(prefix?: string): string;
                }

                namespace ClientAdmission {

                    /** Properties of a ClientAdmission. */
                    interface $Properties {

                        /** ClientAdmission channelName */
                        channelName?: (string|null);

                        /** ClientAdmission securityIdentity */
                        securityIdentity?: (string|null);

                        /** ClientAdmission normalizedEffectiveMaxMessageBytes */
                        normalizedEffectiveMaxMessageBytes?: (number|null);

                        /** Unknown fields preserved while decoding when enabled */
                        $unknowns?: Uint8Array[];
                    }

                    /** Shape of a ClientAdmission. */
                    type $Shape = zlink.experiment.service.v1.ClientAdmission.$Properties;
                }

                /**
                 * Properties of a ServerAdmission.
                 * @deprecated Use zlink.experiment.service.v1.ServerAdmission.$Properties instead.
                 */
                interface IServerAdmission extends zlink.experiment.service.v1.ServerAdmission.$Properties {
                }

                /** Represents a ServerAdmission. */
                class ServerAdmission {

                    /**
                     * Constructs a new ServerAdmission.
                     * @param [properties] Properties to set
                     */
                    constructor(properties?: zlink.experiment.service.v1.ServerAdmission.$Properties);

                    /** Unknown fields preserved while decoding when enabled */
                    $unknowns?: Uint8Array[];

                    /** ServerAdmission channelName. */
                    channelName: string;

                    /** ServerAdmission serverRid. */
                    serverRid: Uint8Array;

                    /** ServerAdmission lifecycleGeneration. */
                    lifecycleGeneration: (number|Long);

                    /** ServerAdmission descriptorRevision. */
                    descriptorRevision: (number|Long);

                    /** ServerAdmission weight. */
                    weight: number;

                    /** ServerAdmission runtimeState. */
                    runtimeState: number;

                    /** ServerAdmission securityIdentity. */
                    securityIdentity: string;

                    /** ServerAdmission normalizedEffectiveMaxMessageBytes. */
                    normalizedEffectiveMaxMessageBytes: number;

                    /** ServerAdmission advertisedEndpoint. */
                    advertisedEndpoint: string;

                    /**
                     * Creates a new ServerAdmission instance using the specified properties.
                     * @param [properties] Properties to set
                     * @returns ServerAdmission instance
                     */
                    static create(properties: zlink.experiment.service.v1.ServerAdmission.$Shape): zlink.experiment.service.v1.ServerAdmission & zlink.experiment.service.v1.ServerAdmission.$Shape;
                    static create(properties?: zlink.experiment.service.v1.ServerAdmission.$Properties): zlink.experiment.service.v1.ServerAdmission;

                    /**
                     * Encodes the specified ServerAdmission message. Does not implicitly {@link zlink.experiment.service.v1.ServerAdmission.verify|verify} messages.
                     * @param message ServerAdmission message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encode(message: zlink.experiment.service.v1.ServerAdmission.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Encodes the specified ServerAdmission message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.ServerAdmission.verify|verify} messages.
                     * @param message ServerAdmission message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encodeDelimited(message: zlink.experiment.service.v1.ServerAdmission.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Decodes a ServerAdmission message from the specified reader or buffer.
                     * @param reader Reader or buffer to decode from
                     * @param [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.ServerAdmission & zlink.experiment.service.v1.ServerAdmission.$Shape} ServerAdmission
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decode(reader: ($protobuf.Reader|Uint8Array), length?: number): zlink.experiment.service.v1.ServerAdmission & zlink.experiment.service.v1.ServerAdmission.$Shape;

                    /**
                     * Decodes a ServerAdmission message from the specified reader or buffer, length delimited.
                     * @param reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.ServerAdmission & zlink.experiment.service.v1.ServerAdmission.$Shape} ServerAdmission
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decodeDelimited(reader: ($protobuf.Reader|Uint8Array)): zlink.experiment.service.v1.ServerAdmission & zlink.experiment.service.v1.ServerAdmission.$Shape;

                    /**
                     * Verifies a ServerAdmission message.
                     * @param message Plain object to verify
                     * @returns `null` if valid, otherwise the reason why it is not
                     */
                    static verify(message: { [k: string]: any }): (string|null);

                    /**
                     * Creates a ServerAdmission message from a plain object. Also converts values to their respective internal types.
                     * @param object Plain object
                     * @returns ServerAdmission
                     */
                    static fromObject(object: { [k: string]: any }): zlink.experiment.service.v1.ServerAdmission;

                    /**
                     * Creates a plain object from a ServerAdmission message. Also converts values to other types if specified.
                     * @param message ServerAdmission
                     * @param [options] Conversion options
                     * @returns Plain object
                     */
                    static toObject(message: zlink.experiment.service.v1.ServerAdmission, options?: $protobuf.IConversionOptions): { [k: string]: any };

                    /**
                     * Converts this ServerAdmission to JSON.
                     * @returns JSON object
                     */
                    toJSON(): { [k: string]: any };

                    /**
                     * Gets the type url for ServerAdmission
                     * @param [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns The type url
                     */
                    static getTypeUrl(prefix?: string): string;
                }

                namespace ServerAdmission {

                    /** Properties of a ServerAdmission. */
                    interface $Properties {

                        /** ServerAdmission channelName */
                        channelName?: (string|null);

                        /** ServerAdmission serverRid */
                        serverRid?: (Uint8Array|null);

                        /** ServerAdmission lifecycleGeneration */
                        lifecycleGeneration?: (number|Long|null);

                        /** ServerAdmission descriptorRevision */
                        descriptorRevision?: (number|Long|null);

                        /** ServerAdmission weight */
                        weight?: (number|null);

                        /** ServerAdmission runtimeState */
                        runtimeState?: (number|null);

                        /** ServerAdmission securityIdentity */
                        securityIdentity?: (string|null);

                        /** ServerAdmission normalizedEffectiveMaxMessageBytes */
                        normalizedEffectiveMaxMessageBytes?: (number|null);

                        /** ServerAdmission advertisedEndpoint */
                        advertisedEndpoint?: (string|null);

                        /** Unknown fields preserved while decoding when enabled */
                        $unknowns?: Uint8Array[];
                    }

                    /** Shape of a ServerAdmission. */
                    type $Shape = zlink.experiment.service.v1.ServerAdmission.$Properties;
                }

                /**
                 * Properties of a ChannelEntry.
                 * @deprecated Use zlink.experiment.service.v1.ChannelEntry.$Properties instead.
                 */
                interface IChannelEntry extends zlink.experiment.service.v1.ChannelEntry.$Properties {
                }

                /** Represents a ChannelEntry. */
                class ChannelEntry {

                    /**
                     * Constructs a new ChannelEntry.
                     * @param [properties] Properties to set
                     */
                    constructor(properties?: zlink.experiment.service.v1.ChannelEntry.$Properties);

                    /** Unknown fields preserved while decoding when enabled */
                    $unknowns?: Uint8Array[];

                    /** ChannelEntry channelName. */
                    channelName: string;

                    /** ChannelEntry weight. */
                    weight: number;

                    /**
                     * Creates a new ChannelEntry instance using the specified properties.
                     * @param [properties] Properties to set
                     * @returns ChannelEntry instance
                     */
                    static create(properties: zlink.experiment.service.v1.ChannelEntry.$Shape): zlink.experiment.service.v1.ChannelEntry & zlink.experiment.service.v1.ChannelEntry.$Shape;
                    static create(properties?: zlink.experiment.service.v1.ChannelEntry.$Properties): zlink.experiment.service.v1.ChannelEntry;

                    /**
                     * Encodes the specified ChannelEntry message. Does not implicitly {@link zlink.experiment.service.v1.ChannelEntry.verify|verify} messages.
                     * @param message ChannelEntry message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encode(message: zlink.experiment.service.v1.ChannelEntry.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Encodes the specified ChannelEntry message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.ChannelEntry.verify|verify} messages.
                     * @param message ChannelEntry message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encodeDelimited(message: zlink.experiment.service.v1.ChannelEntry.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Decodes a ChannelEntry message from the specified reader or buffer.
                     * @param reader Reader or buffer to decode from
                     * @param [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.ChannelEntry & zlink.experiment.service.v1.ChannelEntry.$Shape} ChannelEntry
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decode(reader: ($protobuf.Reader|Uint8Array), length?: number): zlink.experiment.service.v1.ChannelEntry & zlink.experiment.service.v1.ChannelEntry.$Shape;

                    /**
                     * Decodes a ChannelEntry message from the specified reader or buffer, length delimited.
                     * @param reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.ChannelEntry & zlink.experiment.service.v1.ChannelEntry.$Shape} ChannelEntry
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decodeDelimited(reader: ($protobuf.Reader|Uint8Array)): zlink.experiment.service.v1.ChannelEntry & zlink.experiment.service.v1.ChannelEntry.$Shape;

                    /**
                     * Verifies a ChannelEntry message.
                     * @param message Plain object to verify
                     * @returns `null` if valid, otherwise the reason why it is not
                     */
                    static verify(message: { [k: string]: any }): (string|null);

                    /**
                     * Creates a ChannelEntry message from a plain object. Also converts values to their respective internal types.
                     * @param object Plain object
                     * @returns ChannelEntry
                     */
                    static fromObject(object: { [k: string]: any }): zlink.experiment.service.v1.ChannelEntry;

                    /**
                     * Creates a plain object from a ChannelEntry message. Also converts values to other types if specified.
                     * @param message ChannelEntry
                     * @param [options] Conversion options
                     * @returns Plain object
                     */
                    static toObject(message: zlink.experiment.service.v1.ChannelEntry, options?: $protobuf.IConversionOptions): { [k: string]: any };

                    /**
                     * Converts this ChannelEntry to JSON.
                     * @returns JSON object
                     */
                    toJSON(): { [k: string]: any };

                    /**
                     * Gets the type url for ChannelEntry
                     * @param [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns The type url
                     */
                    static getTypeUrl(prefix?: string): string;
                }

                namespace ChannelEntry {

                    /** Properties of a ChannelEntry. */
                    interface $Properties {

                        /** ChannelEntry channelName */
                        channelName?: (string|null);

                        /** ChannelEntry weight */
                        weight?: (number|null);

                        /** Unknown fields preserved while decoding when enabled */
                        $unknowns?: Uint8Array[];
                    }

                    /** Shape of a ChannelEntry. */
                    type $Shape = zlink.experiment.service.v1.ChannelEntry.$Properties;
                }

                /**
                 * Properties of a TextList.
                 * @deprecated Use zlink.experiment.service.v1.TextList.$Properties instead.
                 */
                interface ITextList extends zlink.experiment.service.v1.TextList.$Properties {
                }

                /** Represents a TextList. */
                class TextList {

                    /**
                     * Constructs a new TextList.
                     * @param [properties] Properties to set
                     */
                    constructor(properties?: zlink.experiment.service.v1.TextList.$Properties);

                    /** Unknown fields preserved while decoding when enabled */
                    $unknowns?: Uint8Array[];

                    /** TextList values. */
                    values: string[];

                    /**
                     * Creates a new TextList instance using the specified properties.
                     * @param [properties] Properties to set
                     * @returns TextList instance
                     */
                    static create(properties: zlink.experiment.service.v1.TextList.$Shape): zlink.experiment.service.v1.TextList & zlink.experiment.service.v1.TextList.$Shape;
                    static create(properties?: zlink.experiment.service.v1.TextList.$Properties): zlink.experiment.service.v1.TextList;

                    /**
                     * Encodes the specified TextList message. Does not implicitly {@link zlink.experiment.service.v1.TextList.verify|verify} messages.
                     * @param message TextList message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encode(message: zlink.experiment.service.v1.TextList.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Encodes the specified TextList message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.TextList.verify|verify} messages.
                     * @param message TextList message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encodeDelimited(message: zlink.experiment.service.v1.TextList.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Decodes a TextList message from the specified reader or buffer.
                     * @param reader Reader or buffer to decode from
                     * @param [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.TextList & zlink.experiment.service.v1.TextList.$Shape} TextList
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decode(reader: ($protobuf.Reader|Uint8Array), length?: number): zlink.experiment.service.v1.TextList & zlink.experiment.service.v1.TextList.$Shape;

                    /**
                     * Decodes a TextList message from the specified reader or buffer, length delimited.
                     * @param reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.TextList & zlink.experiment.service.v1.TextList.$Shape} TextList
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decodeDelimited(reader: ($protobuf.Reader|Uint8Array)): zlink.experiment.service.v1.TextList & zlink.experiment.service.v1.TextList.$Shape;

                    /**
                     * Verifies a TextList message.
                     * @param message Plain object to verify
                     * @returns `null` if valid, otherwise the reason why it is not
                     */
                    static verify(message: { [k: string]: any }): (string|null);

                    /**
                     * Creates a TextList message from a plain object. Also converts values to their respective internal types.
                     * @param object Plain object
                     * @returns TextList
                     */
                    static fromObject(object: { [k: string]: any }): zlink.experiment.service.v1.TextList;

                    /**
                     * Creates a plain object from a TextList message. Also converts values to other types if specified.
                     * @param message TextList
                     * @param [options] Conversion options
                     * @returns Plain object
                     */
                    static toObject(message: zlink.experiment.service.v1.TextList, options?: $protobuf.IConversionOptions): { [k: string]: any };

                    /**
                     * Converts this TextList to JSON.
                     * @returns JSON object
                     */
                    toJSON(): { [k: string]: any };

                    /**
                     * Gets the type url for TextList
                     * @param [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns The type url
                     */
                    static getTypeUrl(prefix?: string): string;
                }

                namespace TextList {

                    /** Properties of a TextList. */
                    interface $Properties {

                        /** TextList values */
                        values?: (string[]|null);

                        /** Unknown fields preserved while decoding when enabled */
                        $unknowns?: Uint8Array[];
                    }

                    /** Shape of a TextList. */
                    type $Shape = zlink.experiment.service.v1.TextList.$Properties;
                }

                /**
                 * Properties of a StatefulCapabilityList.
                 * @deprecated Use zlink.experiment.service.v1.StatefulCapabilityList.$Properties instead.
                 */
                interface IStatefulCapabilityList extends zlink.experiment.service.v1.StatefulCapabilityList.$Properties {
                }

                /** Represents a StatefulCapabilityList. */
                class StatefulCapabilityList {

                    /**
                     * Constructs a new StatefulCapabilityList.
                     * @param [properties] Properties to set
                     */
                    constructor(properties?: zlink.experiment.service.v1.StatefulCapabilityList.$Properties);

                    /** Unknown fields preserved while decoding when enabled */
                    $unknowns?: Uint8Array[];

                    /** StatefulCapabilityList values. */
                    values: zlink.experiment.service.v1.StatefulCapability.$Properties[];

                    /**
                     * Creates a new StatefulCapabilityList instance using the specified properties.
                     * @param [properties] Properties to set
                     * @returns StatefulCapabilityList instance
                     */
                    static create(properties: zlink.experiment.service.v1.StatefulCapabilityList.$Shape): zlink.experiment.service.v1.StatefulCapabilityList & zlink.experiment.service.v1.StatefulCapabilityList.$Shape;
                    static create(properties?: zlink.experiment.service.v1.StatefulCapabilityList.$Properties): zlink.experiment.service.v1.StatefulCapabilityList;

                    /**
                     * Encodes the specified StatefulCapabilityList message. Does not implicitly {@link zlink.experiment.service.v1.StatefulCapabilityList.verify|verify} messages.
                     * @param message StatefulCapabilityList message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encode(message: zlink.experiment.service.v1.StatefulCapabilityList.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Encodes the specified StatefulCapabilityList message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.StatefulCapabilityList.verify|verify} messages.
                     * @param message StatefulCapabilityList message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encodeDelimited(message: zlink.experiment.service.v1.StatefulCapabilityList.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Decodes a StatefulCapabilityList message from the specified reader or buffer.
                     * @param reader Reader or buffer to decode from
                     * @param [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.StatefulCapabilityList & zlink.experiment.service.v1.StatefulCapabilityList.$Shape} StatefulCapabilityList
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decode(reader: ($protobuf.Reader|Uint8Array), length?: number): zlink.experiment.service.v1.StatefulCapabilityList & zlink.experiment.service.v1.StatefulCapabilityList.$Shape;

                    /**
                     * Decodes a StatefulCapabilityList message from the specified reader or buffer, length delimited.
                     * @param reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.StatefulCapabilityList & zlink.experiment.service.v1.StatefulCapabilityList.$Shape} StatefulCapabilityList
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decodeDelimited(reader: ($protobuf.Reader|Uint8Array)): zlink.experiment.service.v1.StatefulCapabilityList & zlink.experiment.service.v1.StatefulCapabilityList.$Shape;

                    /**
                     * Verifies a StatefulCapabilityList message.
                     * @param message Plain object to verify
                     * @returns `null` if valid, otherwise the reason why it is not
                     */
                    static verify(message: { [k: string]: any }): (string|null);

                    /**
                     * Creates a StatefulCapabilityList message from a plain object. Also converts values to their respective internal types.
                     * @param object Plain object
                     * @returns StatefulCapabilityList
                     */
                    static fromObject(object: { [k: string]: any }): zlink.experiment.service.v1.StatefulCapabilityList;

                    /**
                     * Creates a plain object from a StatefulCapabilityList message. Also converts values to other types if specified.
                     * @param message StatefulCapabilityList
                     * @param [options] Conversion options
                     * @returns Plain object
                     */
                    static toObject(message: zlink.experiment.service.v1.StatefulCapabilityList, options?: $protobuf.IConversionOptions): { [k: string]: any };

                    /**
                     * Converts this StatefulCapabilityList to JSON.
                     * @returns JSON object
                     */
                    toJSON(): { [k: string]: any };

                    /**
                     * Gets the type url for StatefulCapabilityList
                     * @param [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns The type url
                     */
                    static getTypeUrl(prefix?: string): string;
                }

                namespace StatefulCapabilityList {

                    /** Properties of a StatefulCapabilityList. */
                    interface $Properties {

                        /** StatefulCapabilityList values */
                        values?: (zlink.experiment.service.v1.StatefulCapability.$Properties[]|null);

                        /** Unknown fields preserved while decoding when enabled */
                        $unknowns?: Uint8Array[];
                    }

                    /** Shape of a StatefulCapabilityList. */
                    type $Shape = zlink.experiment.service.v1.StatefulCapabilityList.$Properties;
                }

                /**
                 * Properties of a StatefulCapability.
                 * @deprecated Use zlink.experiment.service.v1.StatefulCapability.$Properties instead.
                 */
                interface IStatefulCapability extends zlink.experiment.service.v1.StatefulCapability.$Properties {
                }

                /** Represents a StatefulCapability. */
                class StatefulCapability {

                    /**
                     * Constructs a new StatefulCapability.
                     * @param [properties] Properties to set
                     */
                    constructor(properties?: zlink.experiment.service.v1.StatefulCapability.$Properties);

                    /** Unknown fields preserved while decoding when enabled */
                    $unknowns?: Uint8Array[];

                    /** StatefulCapability objectKind. */
                    objectKind: number;

                    /** StatefulCapability type. */
                    type: string;

                    /** StatefulCapability relocationPolicy. */
                    relocationPolicy: number;

                    /** StatefulCapability activeCapacityLimit. */
                    activeCapacityLimit: number;

                    /** StatefulCapability pendingCapacityLimit. */
                    pendingCapacityLimit: number;

                    /** StatefulCapability hasSnapshotAdapter. */
                    hasSnapshotAdapter: boolean;

                    /** StatefulCapability available. */
                    available: (number|Long);

                    /**
                     * Creates a new StatefulCapability instance using the specified properties.
                     * @param [properties] Properties to set
                     * @returns StatefulCapability instance
                     */
                    static create(properties: zlink.experiment.service.v1.StatefulCapability.$Shape): zlink.experiment.service.v1.StatefulCapability & zlink.experiment.service.v1.StatefulCapability.$Shape;
                    static create(properties?: zlink.experiment.service.v1.StatefulCapability.$Properties): zlink.experiment.service.v1.StatefulCapability;

                    /**
                     * Encodes the specified StatefulCapability message. Does not implicitly {@link zlink.experiment.service.v1.StatefulCapability.verify|verify} messages.
                     * @param message StatefulCapability message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encode(message: zlink.experiment.service.v1.StatefulCapability.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Encodes the specified StatefulCapability message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.StatefulCapability.verify|verify} messages.
                     * @param message StatefulCapability message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encodeDelimited(message: zlink.experiment.service.v1.StatefulCapability.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Decodes a StatefulCapability message from the specified reader or buffer.
                     * @param reader Reader or buffer to decode from
                     * @param [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.StatefulCapability & zlink.experiment.service.v1.StatefulCapability.$Shape} StatefulCapability
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decode(reader: ($protobuf.Reader|Uint8Array), length?: number): zlink.experiment.service.v1.StatefulCapability & zlink.experiment.service.v1.StatefulCapability.$Shape;

                    /**
                     * Decodes a StatefulCapability message from the specified reader or buffer, length delimited.
                     * @param reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.StatefulCapability & zlink.experiment.service.v1.StatefulCapability.$Shape} StatefulCapability
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decodeDelimited(reader: ($protobuf.Reader|Uint8Array)): zlink.experiment.service.v1.StatefulCapability & zlink.experiment.service.v1.StatefulCapability.$Shape;

                    /**
                     * Verifies a StatefulCapability message.
                     * @param message Plain object to verify
                     * @returns `null` if valid, otherwise the reason why it is not
                     */
                    static verify(message: { [k: string]: any }): (string|null);

                    /**
                     * Creates a StatefulCapability message from a plain object. Also converts values to their respective internal types.
                     * @param object Plain object
                     * @returns StatefulCapability
                     */
                    static fromObject(object: { [k: string]: any }): zlink.experiment.service.v1.StatefulCapability;

                    /**
                     * Creates a plain object from a StatefulCapability message. Also converts values to other types if specified.
                     * @param message StatefulCapability
                     * @param [options] Conversion options
                     * @returns Plain object
                     */
                    static toObject(message: zlink.experiment.service.v1.StatefulCapability, options?: $protobuf.IConversionOptions): { [k: string]: any };

                    /**
                     * Converts this StatefulCapability to JSON.
                     * @returns JSON object
                     */
                    toJSON(): { [k: string]: any };

                    /**
                     * Gets the type url for StatefulCapability
                     * @param [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns The type url
                     */
                    static getTypeUrl(prefix?: string): string;
                }

                namespace StatefulCapability {

                    /** Properties of a StatefulCapability. */
                    interface $Properties {

                        /** StatefulCapability objectKind */
                        objectKind?: (number|null);

                        /** StatefulCapability type */
                        type?: (string|null);

                        /** StatefulCapability relocationPolicy */
                        relocationPolicy?: (number|null);

                        /** StatefulCapability activeCapacityLimit */
                        activeCapacityLimit?: (number|null);

                        /** StatefulCapability pendingCapacityLimit */
                        pendingCapacityLimit?: (number|null);

                        /** StatefulCapability hasSnapshotAdapter */
                        hasSnapshotAdapter?: (boolean|null);

                        /** StatefulCapability available */
                        available?: (number|Long|null);

                        /** Unknown fields preserved while decoding when enabled */
                        $unknowns?: Uint8Array[];
                    }

                    /** Shape of a StatefulCapability. */
                    type $Shape = zlink.experiment.service.v1.StatefulCapability.$Properties;
                }

                /**
                 * Properties of a DescriptorExtension.
                 * @deprecated Use zlink.experiment.service.v1.DescriptorExtension.$Properties instead.
                 */
                interface IDescriptorExtension extends zlink.experiment.service.v1.DescriptorExtension.$Properties {
                }

                /** Represents a DescriptorExtension. */
                class DescriptorExtension {

                    /**
                     * Constructs a new DescriptorExtension.
                     * @param [properties] Properties to set
                     */
                    constructor(properties?: zlink.experiment.service.v1.DescriptorExtension.$Properties);

                    /** Unknown fields preserved while decoding when enabled */
                    $unknowns?: Uint8Array[];

                    /** DescriptorExtension runtimeState. */
                    runtimeState: number;

                    /** DescriptorExtension applicationVersion. */
                    applicationVersion: (number|Long);

                    /** DescriptorExtension spotTypes. */
                    spotTypes?: (zlink.experiment.service.v1.TextList.$Properties|null);

                    /** DescriptorExtension statefulCapabilities. */
                    statefulCapabilities?: (zlink.experiment.service.v1.StatefulCapabilityList.$Properties|null);

                    /** DescriptorExtension maintenanceWave. */
                    maintenanceWave?: (string|null);

                    /** DescriptorExtension protocolCapabilities. */
                    protocolCapabilities: string[];

                    /** DescriptorExtension objectRole. */
                    objectRole: number;

                    /** DescriptorExtension placementWeight. */
                    placementWeight: number;

                    /** DescriptorExtension activeCapacityLimit. */
                    activeCapacityLimit: number;

                    /** DescriptorExtension pendingCapacityLimit. */
                    pendingCapacityLimit: number;

                    /** DescriptorExtension activeCapacityUsed. */
                    activeCapacityUsed: number;

                    /** DescriptorExtension pendingCapacityUsed. */
                    pendingCapacityUsed: number;

                    /**
                     * Creates a new DescriptorExtension instance using the specified properties.
                     * @param [properties] Properties to set
                     * @returns DescriptorExtension instance
                     */
                    static create(properties: zlink.experiment.service.v1.DescriptorExtension.$Shape): zlink.experiment.service.v1.DescriptorExtension & zlink.experiment.service.v1.DescriptorExtension.$Shape;
                    static create(properties?: zlink.experiment.service.v1.DescriptorExtension.$Properties): zlink.experiment.service.v1.DescriptorExtension;

                    /**
                     * Encodes the specified DescriptorExtension message. Does not implicitly {@link zlink.experiment.service.v1.DescriptorExtension.verify|verify} messages.
                     * @param message DescriptorExtension message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encode(message: zlink.experiment.service.v1.DescriptorExtension.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Encodes the specified DescriptorExtension message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.DescriptorExtension.verify|verify} messages.
                     * @param message DescriptorExtension message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encodeDelimited(message: zlink.experiment.service.v1.DescriptorExtension.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Decodes a DescriptorExtension message from the specified reader or buffer.
                     * @param reader Reader or buffer to decode from
                     * @param [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.DescriptorExtension & zlink.experiment.service.v1.DescriptorExtension.$Shape} DescriptorExtension
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decode(reader: ($protobuf.Reader|Uint8Array), length?: number): zlink.experiment.service.v1.DescriptorExtension & zlink.experiment.service.v1.DescriptorExtension.$Shape;

                    /**
                     * Decodes a DescriptorExtension message from the specified reader or buffer, length delimited.
                     * @param reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.DescriptorExtension & zlink.experiment.service.v1.DescriptorExtension.$Shape} DescriptorExtension
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decodeDelimited(reader: ($protobuf.Reader|Uint8Array)): zlink.experiment.service.v1.DescriptorExtension & zlink.experiment.service.v1.DescriptorExtension.$Shape;

                    /**
                     * Verifies a DescriptorExtension message.
                     * @param message Plain object to verify
                     * @returns `null` if valid, otherwise the reason why it is not
                     */
                    static verify(message: { [k: string]: any }): (string|null);

                    /**
                     * Creates a DescriptorExtension message from a plain object. Also converts values to their respective internal types.
                     * @param object Plain object
                     * @returns DescriptorExtension
                     */
                    static fromObject(object: { [k: string]: any }): zlink.experiment.service.v1.DescriptorExtension;

                    /**
                     * Creates a plain object from a DescriptorExtension message. Also converts values to other types if specified.
                     * @param message DescriptorExtension
                     * @param [options] Conversion options
                     * @returns Plain object
                     */
                    static toObject(message: zlink.experiment.service.v1.DescriptorExtension, options?: $protobuf.IConversionOptions): { [k: string]: any };

                    /**
                     * Converts this DescriptorExtension to JSON.
                     * @returns JSON object
                     */
                    toJSON(): { [k: string]: any };

                    /**
                     * Gets the type url for DescriptorExtension
                     * @param [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns The type url
                     */
                    static getTypeUrl(prefix?: string): string;
                }

                namespace DescriptorExtension {

                    /** Properties of a DescriptorExtension. */
                    interface $Properties {

                        /** DescriptorExtension runtimeState */
                        runtimeState?: (number|null);

                        /** DescriptorExtension applicationVersion */
                        applicationVersion?: (number|Long|null);

                        /** DescriptorExtension spotTypes */
                        spotTypes?: (zlink.experiment.service.v1.TextList.$Properties|null);

                        /** DescriptorExtension statefulCapabilities */
                        statefulCapabilities?: (zlink.experiment.service.v1.StatefulCapabilityList.$Properties|null);

                        /** DescriptorExtension maintenanceWave */
                        maintenanceWave?: (string|null);

                        /** DescriptorExtension protocolCapabilities */
                        protocolCapabilities?: (string[]|null);

                        /** DescriptorExtension objectRole */
                        objectRole?: (number|null);

                        /** DescriptorExtension placementWeight */
                        placementWeight?: (number|null);

                        /** DescriptorExtension activeCapacityLimit */
                        activeCapacityLimit?: (number|null);

                        /** DescriptorExtension pendingCapacityLimit */
                        pendingCapacityLimit?: (number|null);

                        /** DescriptorExtension activeCapacityUsed */
                        activeCapacityUsed?: (number|null);

                        /** DescriptorExtension pendingCapacityUsed */
                        pendingCapacityUsed?: (number|null);

                        /** Unknown fields preserved while decoding when enabled */
                        $unknowns?: Uint8Array[];
                    }

                    /** Shape of a DescriptorExtension. */
                    type $Shape = zlink.experiment.service.v1.DescriptorExtension.$Properties;
                }

                /**
                 * Properties of a RouteFence.
                 * @deprecated Use zlink.experiment.service.v1.RouteFence.$Properties instead.
                 */
                interface IRouteFence extends zlink.experiment.service.v1.RouteFence.$Properties {
                }

                /** Represents a RouteFence. */
                class RouteFence {

                    /**
                     * Constructs a new RouteFence.
                     * @param [properties] Properties to set
                     */
                    constructor(properties?: zlink.experiment.service.v1.RouteFence.$Properties);

                    /** Unknown fields preserved while decoding when enabled */
                    $unknowns?: Uint8Array[];

                    /** RouteFence id. */
                    id: string;

                    /** RouteFence generation. */
                    generation: (number|Long);

                    /** RouteFence targetNodeRid. */
                    targetNodeRid: Uint8Array;

                    /** RouteFence targetNodeGeneration. */
                    targetNodeGeneration: (number|Long);

                    /** RouteFence expectedAuthorityOwnerGeneration. */
                    expectedAuthorityOwnerGeneration: (number|Long);

                    /** RouteFence expectedOwnerLeaseGeneration. */
                    expectedOwnerLeaseGeneration: (number|Long);

                    /**
                     * Creates a new RouteFence instance using the specified properties.
                     * @param [properties] Properties to set
                     * @returns RouteFence instance
                     */
                    static create(properties: zlink.experiment.service.v1.RouteFence.$Shape): zlink.experiment.service.v1.RouteFence & zlink.experiment.service.v1.RouteFence.$Shape;
                    static create(properties?: zlink.experiment.service.v1.RouteFence.$Properties): zlink.experiment.service.v1.RouteFence;

                    /**
                     * Encodes the specified RouteFence message. Does not implicitly {@link zlink.experiment.service.v1.RouteFence.verify|verify} messages.
                     * @param message RouteFence message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encode(message: zlink.experiment.service.v1.RouteFence.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Encodes the specified RouteFence message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.RouteFence.verify|verify} messages.
                     * @param message RouteFence message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encodeDelimited(message: zlink.experiment.service.v1.RouteFence.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Decodes a RouteFence message from the specified reader or buffer.
                     * @param reader Reader or buffer to decode from
                     * @param [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.RouteFence & zlink.experiment.service.v1.RouteFence.$Shape} RouteFence
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decode(reader: ($protobuf.Reader|Uint8Array), length?: number): zlink.experiment.service.v1.RouteFence & zlink.experiment.service.v1.RouteFence.$Shape;

                    /**
                     * Decodes a RouteFence message from the specified reader or buffer, length delimited.
                     * @param reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.RouteFence & zlink.experiment.service.v1.RouteFence.$Shape} RouteFence
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decodeDelimited(reader: ($protobuf.Reader|Uint8Array)): zlink.experiment.service.v1.RouteFence & zlink.experiment.service.v1.RouteFence.$Shape;

                    /**
                     * Verifies a RouteFence message.
                     * @param message Plain object to verify
                     * @returns `null` if valid, otherwise the reason why it is not
                     */
                    static verify(message: { [k: string]: any }): (string|null);

                    /**
                     * Creates a RouteFence message from a plain object. Also converts values to their respective internal types.
                     * @param object Plain object
                     * @returns RouteFence
                     */
                    static fromObject(object: { [k: string]: any }): zlink.experiment.service.v1.RouteFence;

                    /**
                     * Creates a plain object from a RouteFence message. Also converts values to other types if specified.
                     * @param message RouteFence
                     * @param [options] Conversion options
                     * @returns Plain object
                     */
                    static toObject(message: zlink.experiment.service.v1.RouteFence, options?: $protobuf.IConversionOptions): { [k: string]: any };

                    /**
                     * Converts this RouteFence to JSON.
                     * @returns JSON object
                     */
                    toJSON(): { [k: string]: any };

                    /**
                     * Gets the type url for RouteFence
                     * @param [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns The type url
                     */
                    static getTypeUrl(prefix?: string): string;
                }

                namespace RouteFence {

                    /** Properties of a RouteFence. */
                    interface $Properties {

                        /** RouteFence id */
                        id?: (string|null);

                        /** RouteFence generation */
                        generation?: (number|Long|null);

                        /** RouteFence targetNodeRid */
                        targetNodeRid?: (Uint8Array|null);

                        /** RouteFence targetNodeGeneration */
                        targetNodeGeneration?: (number|Long|null);

                        /** RouteFence expectedAuthorityOwnerGeneration */
                        expectedAuthorityOwnerGeneration?: (number|Long|null);

                        /** RouteFence expectedOwnerLeaseGeneration */
                        expectedOwnerLeaseGeneration?: (number|Long|null);

                        /** Unknown fields preserved while decoding when enabled */
                        $unknowns?: Uint8Array[];
                    }

                    /** Shape of a RouteFence. */
                    type $Shape = zlink.experiment.service.v1.RouteFence.$Properties;
                }

                /**
                 * Properties of an ApplicationPayload.
                 * @deprecated Use zlink.experiment.service.v1.ApplicationPayload.$Properties instead.
                 */
                interface IApplicationPayload extends zlink.experiment.service.v1.ApplicationPayload.$Properties {
                }

                /** Represents an ApplicationPayload. */
                class ApplicationPayload {

                    /**
                     * Constructs a new ApplicationPayload.
                     * @param [properties] Properties to set
                     */
                    constructor(properties?: zlink.experiment.service.v1.ApplicationPayload.$Properties);

                    /** Unknown fields preserved while decoding when enabled */
                    $unknowns?: Uint8Array[];

                    /** ApplicationPayload packetName. */
                    packetName: string;

                    /** ApplicationPayload contentType. */
                    contentType: string;

                    /** ApplicationPayload payload. */
                    payload: Uint8Array;

                    /**
                     * Creates a new ApplicationPayload instance using the specified properties.
                     * @param [properties] Properties to set
                     * @returns ApplicationPayload instance
                     */
                    static create(properties: zlink.experiment.service.v1.ApplicationPayload.$Shape): zlink.experiment.service.v1.ApplicationPayload & zlink.experiment.service.v1.ApplicationPayload.$Shape;
                    static create(properties?: zlink.experiment.service.v1.ApplicationPayload.$Properties): zlink.experiment.service.v1.ApplicationPayload;

                    /**
                     * Encodes the specified ApplicationPayload message. Does not implicitly {@link zlink.experiment.service.v1.ApplicationPayload.verify|verify} messages.
                     * @param message ApplicationPayload message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encode(message: zlink.experiment.service.v1.ApplicationPayload.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Encodes the specified ApplicationPayload message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.ApplicationPayload.verify|verify} messages.
                     * @param message ApplicationPayload message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encodeDelimited(message: zlink.experiment.service.v1.ApplicationPayload.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Decodes an ApplicationPayload message from the specified reader or buffer.
                     * @param reader Reader or buffer to decode from
                     * @param [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.ApplicationPayload & zlink.experiment.service.v1.ApplicationPayload.$Shape} ApplicationPayload
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decode(reader: ($protobuf.Reader|Uint8Array), length?: number): zlink.experiment.service.v1.ApplicationPayload & zlink.experiment.service.v1.ApplicationPayload.$Shape;

                    /**
                     * Decodes an ApplicationPayload message from the specified reader or buffer, length delimited.
                     * @param reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.ApplicationPayload & zlink.experiment.service.v1.ApplicationPayload.$Shape} ApplicationPayload
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decodeDelimited(reader: ($protobuf.Reader|Uint8Array)): zlink.experiment.service.v1.ApplicationPayload & zlink.experiment.service.v1.ApplicationPayload.$Shape;

                    /**
                     * Verifies an ApplicationPayload message.
                     * @param message Plain object to verify
                     * @returns `null` if valid, otherwise the reason why it is not
                     */
                    static verify(message: { [k: string]: any }): (string|null);

                    /**
                     * Creates an ApplicationPayload message from a plain object. Also converts values to their respective internal types.
                     * @param object Plain object
                     * @returns ApplicationPayload
                     */
                    static fromObject(object: { [k: string]: any }): zlink.experiment.service.v1.ApplicationPayload;

                    /**
                     * Creates a plain object from an ApplicationPayload message. Also converts values to other types if specified.
                     * @param message ApplicationPayload
                     * @param [options] Conversion options
                     * @returns Plain object
                     */
                    static toObject(message: zlink.experiment.service.v1.ApplicationPayload, options?: $protobuf.IConversionOptions): { [k: string]: any };

                    /**
                     * Converts this ApplicationPayload to JSON.
                     * @returns JSON object
                     */
                    toJSON(): { [k: string]: any };

                    /**
                     * Gets the type url for ApplicationPayload
                     * @param [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns The type url
                     */
                    static getTypeUrl(prefix?: string): string;
                }

                namespace ApplicationPayload {

                    /** Properties of an ApplicationPayload. */
                    interface $Properties {

                        /** ApplicationPayload packetName */
                        packetName?: (string|null);

                        /** ApplicationPayload contentType */
                        contentType?: (string|null);

                        /** ApplicationPayload payload */
                        payload?: (Uint8Array|null);

                        /** Unknown fields preserved while decoding when enabled */
                        $unknowns?: Uint8Array[];
                    }

                    /** Shape of an ApplicationPayload. */
                    type $Shape = zlink.experiment.service.v1.ApplicationPayload.$Properties;
                }

                /**
                 * Properties of a CoordinatorFence.
                 * @deprecated Use zlink.experiment.service.v1.CoordinatorFence.$Properties instead.
                 */
                interface ICoordinatorFence extends zlink.experiment.service.v1.CoordinatorFence.$Properties {
                }

                /** Represents a CoordinatorFence. */
                class CoordinatorFence {

                    /**
                     * Constructs a new CoordinatorFence.
                     * @param [properties] Properties to set
                     */
                    constructor(properties?: zlink.experiment.service.v1.CoordinatorFence.$Properties);

                    /** Unknown fields preserved while decoding when enabled */
                    $unknowns?: Uint8Array[];

                    /** CoordinatorFence ownerId. */
                    ownerId: string;

                    /** CoordinatorFence leaseGeneration. */
                    leaseGeneration: (number|Long);

                    /** CoordinatorFence nodeRid. */
                    nodeRid: Uint8Array;

                    /** CoordinatorFence nodeGeneration. */
                    nodeGeneration: (number|Long);

                    /** CoordinatorFence expectedStoreVersion. */
                    expectedStoreVersion: string;

                    /**
                     * Creates a new CoordinatorFence instance using the specified properties.
                     * @param [properties] Properties to set
                     * @returns CoordinatorFence instance
                     */
                    static create(properties: zlink.experiment.service.v1.CoordinatorFence.$Shape): zlink.experiment.service.v1.CoordinatorFence & zlink.experiment.service.v1.CoordinatorFence.$Shape;
                    static create(properties?: zlink.experiment.service.v1.CoordinatorFence.$Properties): zlink.experiment.service.v1.CoordinatorFence;

                    /**
                     * Encodes the specified CoordinatorFence message. Does not implicitly {@link zlink.experiment.service.v1.CoordinatorFence.verify|verify} messages.
                     * @param message CoordinatorFence message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encode(message: zlink.experiment.service.v1.CoordinatorFence.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Encodes the specified CoordinatorFence message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.CoordinatorFence.verify|verify} messages.
                     * @param message CoordinatorFence message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encodeDelimited(message: zlink.experiment.service.v1.CoordinatorFence.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Decodes a CoordinatorFence message from the specified reader or buffer.
                     * @param reader Reader or buffer to decode from
                     * @param [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.CoordinatorFence & zlink.experiment.service.v1.CoordinatorFence.$Shape} CoordinatorFence
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decode(reader: ($protobuf.Reader|Uint8Array), length?: number): zlink.experiment.service.v1.CoordinatorFence & zlink.experiment.service.v1.CoordinatorFence.$Shape;

                    /**
                     * Decodes a CoordinatorFence message from the specified reader or buffer, length delimited.
                     * @param reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.CoordinatorFence & zlink.experiment.service.v1.CoordinatorFence.$Shape} CoordinatorFence
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decodeDelimited(reader: ($protobuf.Reader|Uint8Array)): zlink.experiment.service.v1.CoordinatorFence & zlink.experiment.service.v1.CoordinatorFence.$Shape;

                    /**
                     * Verifies a CoordinatorFence message.
                     * @param message Plain object to verify
                     * @returns `null` if valid, otherwise the reason why it is not
                     */
                    static verify(message: { [k: string]: any }): (string|null);

                    /**
                     * Creates a CoordinatorFence message from a plain object. Also converts values to their respective internal types.
                     * @param object Plain object
                     * @returns CoordinatorFence
                     */
                    static fromObject(object: { [k: string]: any }): zlink.experiment.service.v1.CoordinatorFence;

                    /**
                     * Creates a plain object from a CoordinatorFence message. Also converts values to other types if specified.
                     * @param message CoordinatorFence
                     * @param [options] Conversion options
                     * @returns Plain object
                     */
                    static toObject(message: zlink.experiment.service.v1.CoordinatorFence, options?: $protobuf.IConversionOptions): { [k: string]: any };

                    /**
                     * Converts this CoordinatorFence to JSON.
                     * @returns JSON object
                     */
                    toJSON(): { [k: string]: any };

                    /**
                     * Gets the type url for CoordinatorFence
                     * @param [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns The type url
                     */
                    static getTypeUrl(prefix?: string): string;
                }

                namespace CoordinatorFence {

                    /** Properties of a CoordinatorFence. */
                    interface $Properties {

                        /** CoordinatorFence ownerId */
                        ownerId?: (string|null);

                        /** CoordinatorFence leaseGeneration */
                        leaseGeneration?: (number|Long|null);

                        /** CoordinatorFence nodeRid */
                        nodeRid?: (Uint8Array|null);

                        /** CoordinatorFence nodeGeneration */
                        nodeGeneration?: (number|Long|null);

                        /** CoordinatorFence expectedStoreVersion */
                        expectedStoreVersion?: (string|null);

                        /** Unknown fields preserved while decoding when enabled */
                        $unknowns?: Uint8Array[];
                    }

                    /** Shape of a CoordinatorFence. */
                    type $Shape = zlink.experiment.service.v1.CoordinatorFence.$Properties;
                }

                /**
                 * Properties of a TargetFence.
                 * @deprecated Use zlink.experiment.service.v1.TargetFence.$Properties instead.
                 */
                interface ITargetFence extends zlink.experiment.service.v1.TargetFence.$Properties {
                }

                /** Represents a TargetFence. */
                class TargetFence {

                    /**
                     * Constructs a new TargetFence.
                     * @param [properties] Properties to set
                     */
                    constructor(properties?: zlink.experiment.service.v1.TargetFence.$Properties);

                    /** Unknown fields preserved while decoding when enabled */
                    $unknowns?: Uint8Array[];

                    /** TargetFence nodeRid. */
                    nodeRid: Uint8Array;

                    /** TargetFence nodeGeneration. */
                    nodeGeneration: (number|Long);

                    /** TargetFence ownerId. */
                    ownerId: string;

                    /** TargetFence ownerLeaseGeneration. */
                    ownerLeaseGeneration: (number|Long);

                    /**
                     * Creates a new TargetFence instance using the specified properties.
                     * @param [properties] Properties to set
                     * @returns TargetFence instance
                     */
                    static create(properties: zlink.experiment.service.v1.TargetFence.$Shape): zlink.experiment.service.v1.TargetFence & zlink.experiment.service.v1.TargetFence.$Shape;
                    static create(properties?: zlink.experiment.service.v1.TargetFence.$Properties): zlink.experiment.service.v1.TargetFence;

                    /**
                     * Encodes the specified TargetFence message. Does not implicitly {@link zlink.experiment.service.v1.TargetFence.verify|verify} messages.
                     * @param message TargetFence message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encode(message: zlink.experiment.service.v1.TargetFence.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Encodes the specified TargetFence message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.TargetFence.verify|verify} messages.
                     * @param message TargetFence message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encodeDelimited(message: zlink.experiment.service.v1.TargetFence.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Decodes a TargetFence message from the specified reader or buffer.
                     * @param reader Reader or buffer to decode from
                     * @param [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.TargetFence & zlink.experiment.service.v1.TargetFence.$Shape} TargetFence
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decode(reader: ($protobuf.Reader|Uint8Array), length?: number): zlink.experiment.service.v1.TargetFence & zlink.experiment.service.v1.TargetFence.$Shape;

                    /**
                     * Decodes a TargetFence message from the specified reader or buffer, length delimited.
                     * @param reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.TargetFence & zlink.experiment.service.v1.TargetFence.$Shape} TargetFence
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decodeDelimited(reader: ($protobuf.Reader|Uint8Array)): zlink.experiment.service.v1.TargetFence & zlink.experiment.service.v1.TargetFence.$Shape;

                    /**
                     * Verifies a TargetFence message.
                     * @param message Plain object to verify
                     * @returns `null` if valid, otherwise the reason why it is not
                     */
                    static verify(message: { [k: string]: any }): (string|null);

                    /**
                     * Creates a TargetFence message from a plain object. Also converts values to their respective internal types.
                     * @param object Plain object
                     * @returns TargetFence
                     */
                    static fromObject(object: { [k: string]: any }): zlink.experiment.service.v1.TargetFence;

                    /**
                     * Creates a plain object from a TargetFence message. Also converts values to other types if specified.
                     * @param message TargetFence
                     * @param [options] Conversion options
                     * @returns Plain object
                     */
                    static toObject(message: zlink.experiment.service.v1.TargetFence, options?: $protobuf.IConversionOptions): { [k: string]: any };

                    /**
                     * Converts this TargetFence to JSON.
                     * @returns JSON object
                     */
                    toJSON(): { [k: string]: any };

                    /**
                     * Gets the type url for TargetFence
                     * @param [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns The type url
                     */
                    static getTypeUrl(prefix?: string): string;
                }

                namespace TargetFence {

                    /** Properties of a TargetFence. */
                    interface $Properties {

                        /** TargetFence nodeRid */
                        nodeRid?: (Uint8Array|null);

                        /** TargetFence nodeGeneration */
                        nodeGeneration?: (number|Long|null);

                        /** TargetFence ownerId */
                        ownerId?: (string|null);

                        /** TargetFence ownerLeaseGeneration */
                        ownerLeaseGeneration?: (number|Long|null);

                        /** Unknown fields preserved while decoding when enabled */
                        $unknowns?: Uint8Array[];
                    }

                    /** Shape of a TargetFence. */
                    type $Shape = zlink.experiment.service.v1.TargetFence.$Properties;
                }

                /**
                 * Properties of an OwnedObject.
                 * @deprecated Use zlink.experiment.service.v1.OwnedObject.$Properties instead.
                 */
                interface IOwnedObject extends zlink.experiment.service.v1.OwnedObject.$Properties {
                }

                /** Represents an OwnedObject. */
                class OwnedObject {

                    /**
                     * Constructs a new OwnedObject.
                     * @param [properties] Properties to set
                     */
                    constructor(properties?: zlink.experiment.service.v1.OwnedObject.$Properties);

                    /** Unknown fields preserved while decoding when enabled */
                    $unknowns?: Uint8Array[];

                    /** OwnedObject id. */
                    id: string;

                    /** OwnedObject objectGeneration. */
                    objectGeneration: (number|Long);

                    /** OwnedObject expectedAuthorityOwnerGeneration. */
                    expectedAuthorityOwnerGeneration: (number|Long);

                    /**
                     * Creates a new OwnedObject instance using the specified properties.
                     * @param [properties] Properties to set
                     * @returns OwnedObject instance
                     */
                    static create(properties: zlink.experiment.service.v1.OwnedObject.$Shape): zlink.experiment.service.v1.OwnedObject & zlink.experiment.service.v1.OwnedObject.$Shape;
                    static create(properties?: zlink.experiment.service.v1.OwnedObject.$Properties): zlink.experiment.service.v1.OwnedObject;

                    /**
                     * Encodes the specified OwnedObject message. Does not implicitly {@link zlink.experiment.service.v1.OwnedObject.verify|verify} messages.
                     * @param message OwnedObject message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encode(message: zlink.experiment.service.v1.OwnedObject.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Encodes the specified OwnedObject message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.OwnedObject.verify|verify} messages.
                     * @param message OwnedObject message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encodeDelimited(message: zlink.experiment.service.v1.OwnedObject.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Decodes an OwnedObject message from the specified reader or buffer.
                     * @param reader Reader or buffer to decode from
                     * @param [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.OwnedObject & zlink.experiment.service.v1.OwnedObject.$Shape} OwnedObject
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decode(reader: ($protobuf.Reader|Uint8Array), length?: number): zlink.experiment.service.v1.OwnedObject & zlink.experiment.service.v1.OwnedObject.$Shape;

                    /**
                     * Decodes an OwnedObject message from the specified reader or buffer, length delimited.
                     * @param reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.OwnedObject & zlink.experiment.service.v1.OwnedObject.$Shape} OwnedObject
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decodeDelimited(reader: ($protobuf.Reader|Uint8Array)): zlink.experiment.service.v1.OwnedObject & zlink.experiment.service.v1.OwnedObject.$Shape;

                    /**
                     * Verifies an OwnedObject message.
                     * @param message Plain object to verify
                     * @returns `null` if valid, otherwise the reason why it is not
                     */
                    static verify(message: { [k: string]: any }): (string|null);

                    /**
                     * Creates an OwnedObject message from a plain object. Also converts values to their respective internal types.
                     * @param object Plain object
                     * @returns OwnedObject
                     */
                    static fromObject(object: { [k: string]: any }): zlink.experiment.service.v1.OwnedObject;

                    /**
                     * Creates a plain object from an OwnedObject message. Also converts values to other types if specified.
                     * @param message OwnedObject
                     * @param [options] Conversion options
                     * @returns Plain object
                     */
                    static toObject(message: zlink.experiment.service.v1.OwnedObject, options?: $protobuf.IConversionOptions): { [k: string]: any };

                    /**
                     * Converts this OwnedObject to JSON.
                     * @returns JSON object
                     */
                    toJSON(): { [k: string]: any };

                    /**
                     * Gets the type url for OwnedObject
                     * @param [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns The type url
                     */
                    static getTypeUrl(prefix?: string): string;
                }

                namespace OwnedObject {

                    /** Properties of an OwnedObject. */
                    interface $Properties {

                        /** OwnedObject id */
                        id?: (string|null);

                        /** OwnedObject objectGeneration */
                        objectGeneration?: (number|Long|null);

                        /** OwnedObject expectedAuthorityOwnerGeneration */
                        expectedAuthorityOwnerGeneration?: (number|Long|null);

                        /** Unknown fields preserved while decoding when enabled */
                        $unknowns?: Uint8Array[];
                    }

                    /** Shape of an OwnedObject. */
                    type $Shape = zlink.experiment.service.v1.OwnedObject.$Properties;
                }

                /**
                 * Properties of an InstanceSpot.
                 * @deprecated Use zlink.experiment.service.v1.InstanceSpot.$Properties instead.
                 */
                interface IInstanceSpot extends zlink.experiment.service.v1.InstanceSpot.$Properties {
                }

                /** Represents an InstanceSpot. */
                class InstanceSpot {

                    /**
                     * Constructs a new InstanceSpot.
                     * @param [properties] Properties to set
                     */
                    constructor(properties?: zlink.experiment.service.v1.InstanceSpot.$Properties);

                    /** Unknown fields preserved while decoding when enabled */
                    $unknowns?: Uint8Array[];

                    /** InstanceSpot instanceType. */
                    instanceType: string;

                    /** InstanceSpot spotId. */
                    spotId: string;

                    /** InstanceSpot objectGeneration. */
                    objectGeneration: (number|Long);

                    /**
                     * Creates a new InstanceSpot instance using the specified properties.
                     * @param [properties] Properties to set
                     * @returns InstanceSpot instance
                     */
                    static create(properties: zlink.experiment.service.v1.InstanceSpot.$Shape): zlink.experiment.service.v1.InstanceSpot & zlink.experiment.service.v1.InstanceSpot.$Shape;
                    static create(properties?: zlink.experiment.service.v1.InstanceSpot.$Properties): zlink.experiment.service.v1.InstanceSpot;

                    /**
                     * Encodes the specified InstanceSpot message. Does not implicitly {@link zlink.experiment.service.v1.InstanceSpot.verify|verify} messages.
                     * @param message InstanceSpot message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encode(message: zlink.experiment.service.v1.InstanceSpot.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Encodes the specified InstanceSpot message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.InstanceSpot.verify|verify} messages.
                     * @param message InstanceSpot message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encodeDelimited(message: zlink.experiment.service.v1.InstanceSpot.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Decodes an InstanceSpot message from the specified reader or buffer.
                     * @param reader Reader or buffer to decode from
                     * @param [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.InstanceSpot & zlink.experiment.service.v1.InstanceSpot.$Shape} InstanceSpot
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decode(reader: ($protobuf.Reader|Uint8Array), length?: number): zlink.experiment.service.v1.InstanceSpot & zlink.experiment.service.v1.InstanceSpot.$Shape;

                    /**
                     * Decodes an InstanceSpot message from the specified reader or buffer, length delimited.
                     * @param reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.InstanceSpot & zlink.experiment.service.v1.InstanceSpot.$Shape} InstanceSpot
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decodeDelimited(reader: ($protobuf.Reader|Uint8Array)): zlink.experiment.service.v1.InstanceSpot & zlink.experiment.service.v1.InstanceSpot.$Shape;

                    /**
                     * Verifies an InstanceSpot message.
                     * @param message Plain object to verify
                     * @returns `null` if valid, otherwise the reason why it is not
                     */
                    static verify(message: { [k: string]: any }): (string|null);

                    /**
                     * Creates an InstanceSpot message from a plain object. Also converts values to their respective internal types.
                     * @param object Plain object
                     * @returns InstanceSpot
                     */
                    static fromObject(object: { [k: string]: any }): zlink.experiment.service.v1.InstanceSpot;

                    /**
                     * Creates a plain object from an InstanceSpot message. Also converts values to other types if specified.
                     * @param message InstanceSpot
                     * @param [options] Conversion options
                     * @returns Plain object
                     */
                    static toObject(message: zlink.experiment.service.v1.InstanceSpot, options?: $protobuf.IConversionOptions): { [k: string]: any };

                    /**
                     * Converts this InstanceSpot to JSON.
                     * @returns JSON object
                     */
                    toJSON(): { [k: string]: any };

                    /**
                     * Gets the type url for InstanceSpot
                     * @param [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns The type url
                     */
                    static getTypeUrl(prefix?: string): string;
                }

                namespace InstanceSpot {

                    /** Properties of an InstanceSpot. */
                    interface $Properties {

                        /** InstanceSpot instanceType */
                        instanceType?: (string|null);

                        /** InstanceSpot spotId */
                        spotId?: (string|null);

                        /** InstanceSpot objectGeneration */
                        objectGeneration?: (number|Long|null);

                        /** Unknown fields preserved while decoding when enabled */
                        $unknowns?: Uint8Array[];
                    }

                    /** Shape of an InstanceSpot. */
                    type $Shape = zlink.experiment.service.v1.InstanceSpot.$Properties;
                }

                /**
                 * Properties of an ObjectIdentity.
                 * @deprecated Use zlink.experiment.service.v1.ObjectIdentity.$Properties instead.
                 */
                interface IObjectIdentity extends zlink.experiment.service.v1.ObjectIdentity.$Properties {
                }

                /** Represents an ObjectIdentity. */
                class ObjectIdentity {

                    /**
                     * Constructs a new ObjectIdentity.
                     * @param [properties] Properties to set
                     */
                    constructor(properties?: zlink.experiment.service.v1.ObjectIdentity.$Properties);

                    /** Unknown fields preserved while decoding when enabled */
                    $unknowns?: Uint8Array[];

                    /** ObjectIdentity actor. */
                    actor?: (zlink.experiment.service.v1.OwnedObject.$Properties|null);

                    /** ObjectIdentity userSpot. */
                    userSpot?: (zlink.experiment.service.v1.OwnedObject.$Properties|null);

                    /** ObjectIdentity instanceSpot. */
                    instanceSpot?: (zlink.experiment.service.v1.InstanceSpot.$Properties|null);

                    /** ObjectIdentity kind. */
                    kind?: ("actor"|"userSpot"|"instanceSpot");

                    /**
                     * Creates a new ObjectIdentity instance using the specified properties.
                     * @param [properties] Properties to set
                     * @returns ObjectIdentity instance
                     */
                    static create(properties: zlink.experiment.service.v1.ObjectIdentity.$Shape): zlink.experiment.service.v1.ObjectIdentity & zlink.experiment.service.v1.ObjectIdentity.$Shape;
                    static create(properties?: zlink.experiment.service.v1.ObjectIdentity.$Properties): zlink.experiment.service.v1.ObjectIdentity;

                    /**
                     * Encodes the specified ObjectIdentity message. Does not implicitly {@link zlink.experiment.service.v1.ObjectIdentity.verify|verify} messages.
                     * @param message ObjectIdentity message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encode(message: zlink.experiment.service.v1.ObjectIdentity.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Encodes the specified ObjectIdentity message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.ObjectIdentity.verify|verify} messages.
                     * @param message ObjectIdentity message or plain object to encode
                     * @param [writer] Writer to encode to
                     * @returns Writer
                     */
                    static encodeDelimited(message: zlink.experiment.service.v1.ObjectIdentity.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                    /**
                     * Decodes an ObjectIdentity message from the specified reader or buffer.
                     * @param reader Reader or buffer to decode from
                     * @param [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.ObjectIdentity & zlink.experiment.service.v1.ObjectIdentity.$Shape} ObjectIdentity
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decode(reader: ($protobuf.Reader|Uint8Array), length?: number): zlink.experiment.service.v1.ObjectIdentity & zlink.experiment.service.v1.ObjectIdentity.$Shape;

                    /**
                     * Decodes an ObjectIdentity message from the specified reader or buffer, length delimited.
                     * @param reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.ObjectIdentity & zlink.experiment.service.v1.ObjectIdentity.$Shape} ObjectIdentity
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    static decodeDelimited(reader: ($protobuf.Reader|Uint8Array)): zlink.experiment.service.v1.ObjectIdentity & zlink.experiment.service.v1.ObjectIdentity.$Shape;

                    /**
                     * Verifies an ObjectIdentity message.
                     * @param message Plain object to verify
                     * @returns `null` if valid, otherwise the reason why it is not
                     */
                    static verify(message: { [k: string]: any }): (string|null);

                    /**
                     * Creates an ObjectIdentity message from a plain object. Also converts values to their respective internal types.
                     * @param object Plain object
                     * @returns ObjectIdentity
                     */
                    static fromObject(object: { [k: string]: any }): zlink.experiment.service.v1.ObjectIdentity;

                    /**
                     * Creates a plain object from an ObjectIdentity message. Also converts values to other types if specified.
                     * @param message ObjectIdentity
                     * @param [options] Conversion options
                     * @returns Plain object
                     */
                    static toObject(message: zlink.experiment.service.v1.ObjectIdentity, options?: $protobuf.IConversionOptions): { [k: string]: any };

                    /**
                     * Converts this ObjectIdentity to JSON.
                     * @returns JSON object
                     */
                    toJSON(): { [k: string]: any };

                    /**
                     * Gets the type url for ObjectIdentity
                     * @param [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns The type url
                     */
                    static getTypeUrl(prefix?: string): string;
                }

                namespace ObjectIdentity {

                    /** Properties of an ObjectIdentity. */
                    interface $Properties {

                        /** ObjectIdentity actor */
                        actor?: (zlink.experiment.service.v1.OwnedObject.$Properties|null);

                        /** ObjectIdentity userSpot */
                        userSpot?: (zlink.experiment.service.v1.OwnedObject.$Properties|null);

                        /** ObjectIdentity instanceSpot */
                        instanceSpot?: (zlink.experiment.service.v1.InstanceSpot.$Properties|null);

                        /** ObjectIdentity kind */
                        kind?: ("actor"|"userSpot"|"instanceSpot");

                        /** Unknown fields preserved while decoding when enabled */
                        $unknowns?: Uint8Array[];
                    }

                    /** Narrowed shape of an ObjectIdentity. */
                    type $Shape = {
                      actor?: zlink.experiment.service.v1.OwnedObject.$Shape|null;
                      userSpot?: zlink.experiment.service.v1.OwnedObject.$Shape|null;
                      instanceSpot?: zlink.experiment.service.v1.InstanceSpot.$Shape|null;
                      $unknowns?: Uint8Array[];
                    } & (
                      ({ kind?: undefined; actor?: null; userSpot?: null; instanceSpot?: null }|{ kind?: "actor"; actor: zlink.experiment.service.v1.OwnedObject.$Shape; userSpot?: null; instanceSpot?: null }|{ kind?: "userSpot"; actor?: null; userSpot: zlink.experiment.service.v1.OwnedObject.$Shape; instanceSpot?: null }|{ kind?: "instanceSpot"; actor?: null; userSpot?: null; instanceSpot: zlink.experiment.service.v1.InstanceSpot.$Shape })
                    );
                }
            }
        }
    }
}
