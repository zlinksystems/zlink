/*eslint-disable block-scoped-var, id-length, no-control-regex, no-magic-numbers, no-mixed-operators, no-prototype-builtins, no-redeclare, no-shadow, no-var, sort-vars, default-case, jsdoc/require-param*/
"use strict";

var $protobuf = require("protobufjs/minimal");

// Common aliases
var $Reader = $protobuf.Reader, $Writer = $protobuf.Writer, $util = $protobuf.util;
var $Object = $util.global.Object, $undefined = $util.global.undefined, $Error = $util.global.Error, $RangeError = $util.global.RangeError, $TypeError = $util.global.TypeError, $String = $util.global.String, $Number = $util.global.Number, $parseInt = $util.global.parseInt, $BigInt = $util.global.BigInt, $Array = $util.global.Array, $Boolean = $util.global.Boolean;

// Exported root namespace
var $root = $protobuf.roots["default"] || ($protobuf.roots["default"] = {});

$root.zlink = (function() {

    /**
     * Namespace zlink.
     * @exports zlink
     * @namespace
     */
    var zlink = {};

    zlink.experiment = (function() {

        /**
         * Namespace experiment.
         * @memberof zlink
         * @namespace
         */
        var experiment = {};

        experiment.service = (function() {

            /**
             * Namespace service.
             * @memberof zlink.experiment
             * @namespace
             */
            var service = {};

            service.v1 = (function() {

                /**
                 * Namespace v1.
                 * @memberof zlink.experiment.service
                 * @namespace
                 */
                var v1 = {};

                v1.ActorRef = (function() {

                    /**
                     * Properties of an ActorRef.
                     * @typedef {Object} zlink.experiment.service.v1.ActorRef.$Properties
                     * @property {string|null} [actorId] ActorRef actorId
                     * @property {number|Long|null} [objectGeneration] ActorRef objectGeneration
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */

                    /**
                     * Properties of an ActorRef.
                     * @memberof zlink.experiment.service.v1
                     * @interface IActorRef
                     * @augments zlink.experiment.service.v1.ActorRef.$Properties
                     * @deprecated Use zlink.experiment.service.v1.ActorRef.$Properties instead.
                     */

                    /**
                     * Shape of an ActorRef.
                     * @typedef {zlink.experiment.service.v1.ActorRef.$Properties} zlink.experiment.service.v1.ActorRef.$Shape
                     */

                    /**
                     * Constructs a new ActorRef.
                     * @memberof zlink.experiment.service.v1
                     * @classdesc Represents an ActorRef.
                     * @constructor
                     * @param {zlink.experiment.service.v1.ActorRef.$Properties=} [properties] Properties to set
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */
                    var ActorRef = function (properties) {
                        if (properties)
                            for (var keys = $Object.keys(properties), i = 0; i < keys.length; ++i)
                                if (properties[keys[i]] != null && keys[i] !== "__proto__")
                                    this[keys[i]] = properties[keys[i]];
                    };

                    /**
                     * ActorRef actorId.
                     * @member {string} actorId
                     * @memberof zlink.experiment.service.v1.ActorRef
                     * @instance
                     */
                    ActorRef.prototype.actorId = "";

                    /**
                     * ActorRef objectGeneration.
                     * @member {number|Long} objectGeneration
                     * @memberof zlink.experiment.service.v1.ActorRef
                     * @instance
                     */
                    ActorRef.prototype.objectGeneration = $util.Long ? $util.Long.fromBits(0,0,true) : 0;

                    /**
                     * Creates a new ActorRef instance using the specified properties.
                     * @function create
                     * @memberof zlink.experiment.service.v1.ActorRef
                     * @static
                     * @param {zlink.experiment.service.v1.ActorRef.$Properties=} [properties] Properties to set
                     * @returns {zlink.experiment.service.v1.ActorRef} ActorRef instance
                     * @type {{
                     *   (properties: zlink.experiment.service.v1.ActorRef.$Shape): zlink.experiment.service.v1.ActorRef & zlink.experiment.service.v1.ActorRef.$Shape;
                     *   (properties?: zlink.experiment.service.v1.ActorRef.$Properties): zlink.experiment.service.v1.ActorRef;
                     * }}
                     */
                    ActorRef.create = function(properties) {
                        return new ActorRef(properties);
                    };

                    /**
                     * Encodes the specified ActorRef message. Does not implicitly {@link zlink.experiment.service.v1.ActorRef.verify|verify} messages.
                     * @function encode
                     * @memberof zlink.experiment.service.v1.ActorRef
                     * @static
                     * @param {zlink.experiment.service.v1.ActorRef.$Properties} message ActorRef message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    ActorRef.encode = function (message, writer, _depth) {
                        if (!writer)
                            writer = $Writer.create();
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        if (message.actorId != null && $Object.hasOwnProperty.call(message, "actorId") && message.actorId !== "")
                            writer.uint32(/* id 1, wireType 2 =*/10).string(message.actorId);
                        if (message.objectGeneration != null && $Object.hasOwnProperty.call(message, "objectGeneration") && (typeof message.objectGeneration === "object" ? message.objectGeneration.low || message.objectGeneration.high : message.objectGeneration !== 0))
                            writer.uint32(/* id 2, wireType 0 =*/16).uint64(message.objectGeneration);
                        if (message.$unknowns != null && $Object.hasOwnProperty.call(message, "$unknowns"))
                            for (var i = 0; i < message.$unknowns.length; ++i)
                                writer.raw(message.$unknowns[i]);
                        return writer;
                    };

                    /**
                     * Encodes the specified ActorRef message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.ActorRef.verify|verify} messages.
                     * @function encodeDelimited
                     * @memberof zlink.experiment.service.v1.ActorRef
                     * @static
                     * @param {zlink.experiment.service.v1.ActorRef.$Properties} message ActorRef message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    ActorRef.encodeDelimited = function(message, writer) {
                        return this.encode(message, (writer || $Writer.create()).fork()).ldelim();
                    };

                    /**
                     * Decodes an ActorRef message from the specified reader or buffer.
                     * @function decode
                     * @memberof zlink.experiment.service.v1.ActorRef
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @param {number} [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.ActorRef & zlink.experiment.service.v1.ActorRef.$Shape} ActorRef
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    ActorRef.decode = function (reader, length, _end, _depth, _target) {
                        if (!(reader instanceof $Reader))
                            reader = $Reader.create(reader);
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $Reader.recursionLimit)
                            throw $Error("max depth exceeded");
                        var end, message, value;
                        if (length === $undefined)
                            end = reader.len;
                        else {
                            end = reader.pos + length;
                            if (end > reader.len)
                                throw $RangeError("index out of range");
                            length = reader.len;
                            reader.len = end;
                        }
                        message = _target || new $root.zlink.experiment.service.v1.ActorRef();
                        while (reader.pos < end) {
                            var start = reader.pos;
                            var tag = reader.tag();
                            if (tag === _end) {
                                _end = $undefined;
                                break;
                            }
                            var wireType = tag & 7;
                            switch (tag >>>= 3) {
                            case 1: {
                                    if (wireType !== 2)
                                        break;
                                    if ((value = reader.stringVerify()).length)
                                        message.actorId = value;
                                    else
                                        delete message.actorId;
                                    continue;
                                }
                            case 2: {
                                    if (wireType !== 0)
                                        break;
                                    if (typeof (value = reader.uint64()) === "object" ? value.low || value.high : value !== 0)
                                        message.objectGeneration = value;
                                    else
                                        delete message.objectGeneration;
                                    continue;
                                }
                            }
                            reader.skipType(wireType, _depth, tag);
                            if (!reader.discardUnknown) {
                                $util.makeProp(message, "$unknowns", false);
                                (message.$unknowns || (message.$unknowns = [])).push(reader.raw(start, reader.pos));
                            }
                        }
                        if (length !== $undefined) {
                            if (reader.pos !== end)
                                throw $RangeError("index out of range");
                            reader.len = length;
                        }
                        if (_end !== $undefined)
                            throw $Error("missing end group");
                        return message;
                    };

                    /**
                     * Decodes an ActorRef message from the specified reader or buffer, length delimited.
                     * @function decodeDelimited
                     * @memberof zlink.experiment.service.v1.ActorRef
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.ActorRef & zlink.experiment.service.v1.ActorRef.$Shape} ActorRef
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    ActorRef.decodeDelimited = function(reader) {
                        if (!(reader instanceof $Reader))
                            reader = new $Reader(reader);
                        return this.decode(reader, reader.size());
                    };

                    /**
                     * Verifies an ActorRef message.
                     * @function verify
                     * @memberof zlink.experiment.service.v1.ActorRef
                     * @static
                     * @param {Object.<string,*>} message Plain object to verify
                     * @returns {string|null} `null` if valid, otherwise the reason why it is not
                     */
                    ActorRef.verify = function (message, _depth) {
                        if (typeof message !== "object" || message === null)
                            return "object expected";
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            return "max depth exceeded";
                        if (message.actorId != null && $Object.hasOwnProperty.call(message, "actorId"))
                            if (!$util.isString(message.actorId))
                                return "actorId: string expected";
                        if (message.objectGeneration != null && $Object.hasOwnProperty.call(message, "objectGeneration"))
                            if (!$util.isInteger(message.objectGeneration) && !(message.objectGeneration && $util.isInteger(message.objectGeneration.low) && $util.isInteger(message.objectGeneration.high)))
                                return "objectGeneration: integer|Long expected";
                        return null;
                    };

                    /**
                     * Creates an ActorRef message from a plain object. Also converts values to their respective internal types.
                     * @function fromObject
                     * @memberof zlink.experiment.service.v1.ActorRef
                     * @static
                     * @param {Object.<string,*>} object Plain object
                     * @returns {zlink.experiment.service.v1.ActorRef} ActorRef
                     */
                    ActorRef.fromObject = function (object, _depth) {
                        if (object instanceof $root.zlink.experiment.service.v1.ActorRef)
                            return object;
                        if (!$util.isObject(object))
                            throw $TypeError(".zlink.experiment.service.v1.ActorRef: object expected");
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var message = new $root.zlink.experiment.service.v1.ActorRef();
                        if (object.actorId != null)
                            if (typeof object.actorId !== "string" || object.actorId.length)
                                message.actorId = $String(object.actorId);
                        if (object.objectGeneration != null)
                            if (typeof object.objectGeneration === "object" ? object.objectGeneration.low || object.objectGeneration.high : $Number(object.objectGeneration) !== 0)
                                if ($util.Long)
                                    message.objectGeneration = $util.Long.fromValue(object.objectGeneration, true);
                                else if (typeof object.objectGeneration === "string")
                                    message.objectGeneration = $parseInt(object.objectGeneration, 10);
                                else if (typeof object.objectGeneration === "number")
                                    message.objectGeneration = object.objectGeneration;
                                else if (typeof object.objectGeneration === "object")
                                    message.objectGeneration = new $util.LongBits(object.objectGeneration.low >>> 0, object.objectGeneration.high >>> 0).toNumber(true);
                        return message;
                    };

                    /**
                     * Creates a plain object from an ActorRef message. Also converts values to other types if specified.
                     * @function toObject
                     * @memberof zlink.experiment.service.v1.ActorRef
                     * @static
                     * @param {zlink.experiment.service.v1.ActorRef} message ActorRef
                     * @param {$protobuf.IConversionOptions} [options] Conversion options
                     * @returns {Object.<string,*>} Plain object
                     */
                    ActorRef.toObject = function (message, options, _depth) {
                        if (!options)
                            options = {};
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var object = {};
                        if (options.defaults) {
                            object.actorId = "";
                            if ($util.Long) {
                                var long = new $util.Long(0, 0, true);
                                object.objectGeneration = options.longs === $String ? long.toString() : options.longs === $Number ? long.toNumber() : typeof $BigInt !== "undefined" && options.longs === $BigInt ? long.toBigInt() : long;
                            } else
                                object.objectGeneration = options.longs === $String ? "0" : typeof $BigInt !== "undefined" && options.longs === $BigInt ? $BigInt("0") : 0;
                        }
                        if (message.actorId != null && $Object.hasOwnProperty.call(message, "actorId"))
                            object.actorId = message.actorId;
                        if (message.objectGeneration != null && $Object.hasOwnProperty.call(message, "objectGeneration"))
                            if (typeof $BigInt !== "undefined" && options.longs === $BigInt)
                                object.objectGeneration = typeof message.objectGeneration === "number" ? $BigInt(message.objectGeneration) : $util.Long.fromBits(message.objectGeneration.low >>> 0, message.objectGeneration.high >>> 0, true).toBigInt();
                            else if (typeof message.objectGeneration === "number")
                                object.objectGeneration = options.longs === $String ? $String(message.objectGeneration) : message.objectGeneration;
                            else
                                object.objectGeneration = options.longs === $String ? $util.Long.prototype.toString.call(message.objectGeneration) : options.longs === $Number ? new $util.LongBits(message.objectGeneration.low >>> 0, message.objectGeneration.high >>> 0).toNumber(true) : message.objectGeneration;
                        return object;
                    };

                    /**
                     * Converts this ActorRef to JSON.
                     * @function toJSON
                     * @memberof zlink.experiment.service.v1.ActorRef
                     * @instance
                     * @returns {Object.<string,*>} JSON object
                     */
                    ActorRef.prototype.toJSON = function() {
                        return ActorRef.toObject(this, $protobuf.util.toJSONOptions);
                    };

                    /**
                     * Gets the type url for ActorRef
                     * @function getTypeUrl
                     * @memberof zlink.experiment.service.v1.ActorRef
                     * @static
                     * @param {string} [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns {string} The type url
                     */
                    ActorRef.getTypeUrl = function(prefix) {
                        if (prefix === $undefined)
                            prefix = "type.googleapis.com";
                        return prefix + "/zlink.experiment.service.v1.ActorRef";
                    };

                    return ActorRef;
                })();

                v1.SpotRef = (function() {

                    /**
                     * Properties of a SpotRef.
                     * @typedef {Object} zlink.experiment.service.v1.SpotRef.$Properties
                     * @property {string|null} [spotId] SpotRef spotId
                     * @property {number|Long|null} [objectGeneration] SpotRef objectGeneration
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */

                    /**
                     * Properties of a SpotRef.
                     * @memberof zlink.experiment.service.v1
                     * @interface ISpotRef
                     * @augments zlink.experiment.service.v1.SpotRef.$Properties
                     * @deprecated Use zlink.experiment.service.v1.SpotRef.$Properties instead.
                     */

                    /**
                     * Shape of a SpotRef.
                     * @typedef {zlink.experiment.service.v1.SpotRef.$Properties} zlink.experiment.service.v1.SpotRef.$Shape
                     */

                    /**
                     * Constructs a new SpotRef.
                     * @memberof zlink.experiment.service.v1
                     * @classdesc Represents a SpotRef.
                     * @constructor
                     * @param {zlink.experiment.service.v1.SpotRef.$Properties=} [properties] Properties to set
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */
                    var SpotRef = function (properties) {
                        if (properties)
                            for (var keys = $Object.keys(properties), i = 0; i < keys.length; ++i)
                                if (properties[keys[i]] != null && keys[i] !== "__proto__")
                                    this[keys[i]] = properties[keys[i]];
                    };

                    /**
                     * SpotRef spotId.
                     * @member {string} spotId
                     * @memberof zlink.experiment.service.v1.SpotRef
                     * @instance
                     */
                    SpotRef.prototype.spotId = "";

                    /**
                     * SpotRef objectGeneration.
                     * @member {number|Long} objectGeneration
                     * @memberof zlink.experiment.service.v1.SpotRef
                     * @instance
                     */
                    SpotRef.prototype.objectGeneration = $util.Long ? $util.Long.fromBits(0,0,true) : 0;

                    /**
                     * Creates a new SpotRef instance using the specified properties.
                     * @function create
                     * @memberof zlink.experiment.service.v1.SpotRef
                     * @static
                     * @param {zlink.experiment.service.v1.SpotRef.$Properties=} [properties] Properties to set
                     * @returns {zlink.experiment.service.v1.SpotRef} SpotRef instance
                     * @type {{
                     *   (properties: zlink.experiment.service.v1.SpotRef.$Shape): zlink.experiment.service.v1.SpotRef & zlink.experiment.service.v1.SpotRef.$Shape;
                     *   (properties?: zlink.experiment.service.v1.SpotRef.$Properties): zlink.experiment.service.v1.SpotRef;
                     * }}
                     */
                    SpotRef.create = function(properties) {
                        return new SpotRef(properties);
                    };

                    /**
                     * Encodes the specified SpotRef message. Does not implicitly {@link zlink.experiment.service.v1.SpotRef.verify|verify} messages.
                     * @function encode
                     * @memberof zlink.experiment.service.v1.SpotRef
                     * @static
                     * @param {zlink.experiment.service.v1.SpotRef.$Properties} message SpotRef message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    SpotRef.encode = function (message, writer, _depth) {
                        if (!writer)
                            writer = $Writer.create();
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        if (message.spotId != null && $Object.hasOwnProperty.call(message, "spotId") && message.spotId !== "")
                            writer.uint32(/* id 1, wireType 2 =*/10).string(message.spotId);
                        if (message.objectGeneration != null && $Object.hasOwnProperty.call(message, "objectGeneration") && (typeof message.objectGeneration === "object" ? message.objectGeneration.low || message.objectGeneration.high : message.objectGeneration !== 0))
                            writer.uint32(/* id 2, wireType 0 =*/16).uint64(message.objectGeneration);
                        if (message.$unknowns != null && $Object.hasOwnProperty.call(message, "$unknowns"))
                            for (var i = 0; i < message.$unknowns.length; ++i)
                                writer.raw(message.$unknowns[i]);
                        return writer;
                    };

                    /**
                     * Encodes the specified SpotRef message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.SpotRef.verify|verify} messages.
                     * @function encodeDelimited
                     * @memberof zlink.experiment.service.v1.SpotRef
                     * @static
                     * @param {zlink.experiment.service.v1.SpotRef.$Properties} message SpotRef message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    SpotRef.encodeDelimited = function(message, writer) {
                        return this.encode(message, (writer || $Writer.create()).fork()).ldelim();
                    };

                    /**
                     * Decodes a SpotRef message from the specified reader or buffer.
                     * @function decode
                     * @memberof zlink.experiment.service.v1.SpotRef
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @param {number} [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.SpotRef & zlink.experiment.service.v1.SpotRef.$Shape} SpotRef
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    SpotRef.decode = function (reader, length, _end, _depth, _target) {
                        if (!(reader instanceof $Reader))
                            reader = $Reader.create(reader);
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $Reader.recursionLimit)
                            throw $Error("max depth exceeded");
                        var end, message, value;
                        if (length === $undefined)
                            end = reader.len;
                        else {
                            end = reader.pos + length;
                            if (end > reader.len)
                                throw $RangeError("index out of range");
                            length = reader.len;
                            reader.len = end;
                        }
                        message = _target || new $root.zlink.experiment.service.v1.SpotRef();
                        while (reader.pos < end) {
                            var start = reader.pos;
                            var tag = reader.tag();
                            if (tag === _end) {
                                _end = $undefined;
                                break;
                            }
                            var wireType = tag & 7;
                            switch (tag >>>= 3) {
                            case 1: {
                                    if (wireType !== 2)
                                        break;
                                    if ((value = reader.stringVerify()).length)
                                        message.spotId = value;
                                    else
                                        delete message.spotId;
                                    continue;
                                }
                            case 2: {
                                    if (wireType !== 0)
                                        break;
                                    if (typeof (value = reader.uint64()) === "object" ? value.low || value.high : value !== 0)
                                        message.objectGeneration = value;
                                    else
                                        delete message.objectGeneration;
                                    continue;
                                }
                            }
                            reader.skipType(wireType, _depth, tag);
                            if (!reader.discardUnknown) {
                                $util.makeProp(message, "$unknowns", false);
                                (message.$unknowns || (message.$unknowns = [])).push(reader.raw(start, reader.pos));
                            }
                        }
                        if (length !== $undefined) {
                            if (reader.pos !== end)
                                throw $RangeError("index out of range");
                            reader.len = length;
                        }
                        if (_end !== $undefined)
                            throw $Error("missing end group");
                        return message;
                    };

                    /**
                     * Decodes a SpotRef message from the specified reader or buffer, length delimited.
                     * @function decodeDelimited
                     * @memberof zlink.experiment.service.v1.SpotRef
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.SpotRef & zlink.experiment.service.v1.SpotRef.$Shape} SpotRef
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    SpotRef.decodeDelimited = function(reader) {
                        if (!(reader instanceof $Reader))
                            reader = new $Reader(reader);
                        return this.decode(reader, reader.size());
                    };

                    /**
                     * Verifies a SpotRef message.
                     * @function verify
                     * @memberof zlink.experiment.service.v1.SpotRef
                     * @static
                     * @param {Object.<string,*>} message Plain object to verify
                     * @returns {string|null} `null` if valid, otherwise the reason why it is not
                     */
                    SpotRef.verify = function (message, _depth) {
                        if (typeof message !== "object" || message === null)
                            return "object expected";
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            return "max depth exceeded";
                        if (message.spotId != null && $Object.hasOwnProperty.call(message, "spotId"))
                            if (!$util.isString(message.spotId))
                                return "spotId: string expected";
                        if (message.objectGeneration != null && $Object.hasOwnProperty.call(message, "objectGeneration"))
                            if (!$util.isInteger(message.objectGeneration) && !(message.objectGeneration && $util.isInteger(message.objectGeneration.low) && $util.isInteger(message.objectGeneration.high)))
                                return "objectGeneration: integer|Long expected";
                        return null;
                    };

                    /**
                     * Creates a SpotRef message from a plain object. Also converts values to their respective internal types.
                     * @function fromObject
                     * @memberof zlink.experiment.service.v1.SpotRef
                     * @static
                     * @param {Object.<string,*>} object Plain object
                     * @returns {zlink.experiment.service.v1.SpotRef} SpotRef
                     */
                    SpotRef.fromObject = function (object, _depth) {
                        if (object instanceof $root.zlink.experiment.service.v1.SpotRef)
                            return object;
                        if (!$util.isObject(object))
                            throw $TypeError(".zlink.experiment.service.v1.SpotRef: object expected");
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var message = new $root.zlink.experiment.service.v1.SpotRef();
                        if (object.spotId != null)
                            if (typeof object.spotId !== "string" || object.spotId.length)
                                message.spotId = $String(object.spotId);
                        if (object.objectGeneration != null)
                            if (typeof object.objectGeneration === "object" ? object.objectGeneration.low || object.objectGeneration.high : $Number(object.objectGeneration) !== 0)
                                if ($util.Long)
                                    message.objectGeneration = $util.Long.fromValue(object.objectGeneration, true);
                                else if (typeof object.objectGeneration === "string")
                                    message.objectGeneration = $parseInt(object.objectGeneration, 10);
                                else if (typeof object.objectGeneration === "number")
                                    message.objectGeneration = object.objectGeneration;
                                else if (typeof object.objectGeneration === "object")
                                    message.objectGeneration = new $util.LongBits(object.objectGeneration.low >>> 0, object.objectGeneration.high >>> 0).toNumber(true);
                        return message;
                    };

                    /**
                     * Creates a plain object from a SpotRef message. Also converts values to other types if specified.
                     * @function toObject
                     * @memberof zlink.experiment.service.v1.SpotRef
                     * @static
                     * @param {zlink.experiment.service.v1.SpotRef} message SpotRef
                     * @param {$protobuf.IConversionOptions} [options] Conversion options
                     * @returns {Object.<string,*>} Plain object
                     */
                    SpotRef.toObject = function (message, options, _depth) {
                        if (!options)
                            options = {};
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var object = {};
                        if (options.defaults) {
                            object.spotId = "";
                            if ($util.Long) {
                                var long = new $util.Long(0, 0, true);
                                object.objectGeneration = options.longs === $String ? long.toString() : options.longs === $Number ? long.toNumber() : typeof $BigInt !== "undefined" && options.longs === $BigInt ? long.toBigInt() : long;
                            } else
                                object.objectGeneration = options.longs === $String ? "0" : typeof $BigInt !== "undefined" && options.longs === $BigInt ? $BigInt("0") : 0;
                        }
                        if (message.spotId != null && $Object.hasOwnProperty.call(message, "spotId"))
                            object.spotId = message.spotId;
                        if (message.objectGeneration != null && $Object.hasOwnProperty.call(message, "objectGeneration"))
                            if (typeof $BigInt !== "undefined" && options.longs === $BigInt)
                                object.objectGeneration = typeof message.objectGeneration === "number" ? $BigInt(message.objectGeneration) : $util.Long.fromBits(message.objectGeneration.low >>> 0, message.objectGeneration.high >>> 0, true).toBigInt();
                            else if (typeof message.objectGeneration === "number")
                                object.objectGeneration = options.longs === $String ? $String(message.objectGeneration) : message.objectGeneration;
                            else
                                object.objectGeneration = options.longs === $String ? $util.Long.prototype.toString.call(message.objectGeneration) : options.longs === $Number ? new $util.LongBits(message.objectGeneration.low >>> 0, message.objectGeneration.high >>> 0).toNumber(true) : message.objectGeneration;
                        return object;
                    };

                    /**
                     * Converts this SpotRef to JSON.
                     * @function toJSON
                     * @memberof zlink.experiment.service.v1.SpotRef
                     * @instance
                     * @returns {Object.<string,*>} JSON object
                     */
                    SpotRef.prototype.toJSON = function() {
                        return SpotRef.toObject(this, $protobuf.util.toJSONOptions);
                    };

                    /**
                     * Gets the type url for SpotRef
                     * @function getTypeUrl
                     * @memberof zlink.experiment.service.v1.SpotRef
                     * @static
                     * @param {string} [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns {string} The type url
                     */
                    SpotRef.getTypeUrl = function(prefix) {
                        if (prefix === $undefined)
                            prefix = "type.googleapis.com";
                        return prefix + "/zlink.experiment.service.v1.SpotRef";
                    };

                    return SpotRef;
                })();

                v1.ActorRouteFence = (function() {

                    /**
                     * Properties of an ActorRouteFence.
                     * @typedef {Object} zlink.experiment.service.v1.ActorRouteFence.$Properties
                     * @property {string|null} [actorId] ActorRouteFence actorId
                     * @property {number|Long|null} [actorObjectGeneration] ActorRouteFence actorObjectGeneration
                     * @property {Uint8Array|null} [targetNodeRid] ActorRouteFence targetNodeRid
                     * @property {number|Long|null} [targetNodeGeneration] ActorRouteFence targetNodeGeneration
                     * @property {number|Long|null} [expectedAuthorityOwnerGeneration] ActorRouteFence expectedAuthorityOwnerGeneration
                     * @property {number|Long|null} [expectedOwnerLeaseGeneration] ActorRouteFence expectedOwnerLeaseGeneration
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */

                    /**
                     * Properties of an ActorRouteFence.
                     * @memberof zlink.experiment.service.v1
                     * @interface IActorRouteFence
                     * @augments zlink.experiment.service.v1.ActorRouteFence.$Properties
                     * @deprecated Use zlink.experiment.service.v1.ActorRouteFence.$Properties instead.
                     */

                    /**
                     * Shape of an ActorRouteFence.
                     * @typedef {zlink.experiment.service.v1.ActorRouteFence.$Properties} zlink.experiment.service.v1.ActorRouteFence.$Shape
                     */

                    /**
                     * Constructs a new ActorRouteFence.
                     * @memberof zlink.experiment.service.v1
                     * @classdesc Represents an ActorRouteFence.
                     * @constructor
                     * @param {zlink.experiment.service.v1.ActorRouteFence.$Properties=} [properties] Properties to set
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */
                    var ActorRouteFence = function (properties) {
                        if (properties)
                            for (var keys = $Object.keys(properties), i = 0; i < keys.length; ++i)
                                if (properties[keys[i]] != null && keys[i] !== "__proto__")
                                    this[keys[i]] = properties[keys[i]];
                    };

                    /**
                     * ActorRouteFence actorId.
                     * @member {string} actorId
                     * @memberof zlink.experiment.service.v1.ActorRouteFence
                     * @instance
                     */
                    ActorRouteFence.prototype.actorId = "";

                    /**
                     * ActorRouteFence actorObjectGeneration.
                     * @member {number|Long} actorObjectGeneration
                     * @memberof zlink.experiment.service.v1.ActorRouteFence
                     * @instance
                     */
                    ActorRouteFence.prototype.actorObjectGeneration = $util.Long ? $util.Long.fromBits(0,0,true) : 0;

                    /**
                     * ActorRouteFence targetNodeRid.
                     * @member {Uint8Array} targetNodeRid
                     * @memberof zlink.experiment.service.v1.ActorRouteFence
                     * @instance
                     */
                    ActorRouteFence.prototype.targetNodeRid = $util.newBuffer([]);

                    /**
                     * ActorRouteFence targetNodeGeneration.
                     * @member {number|Long} targetNodeGeneration
                     * @memberof zlink.experiment.service.v1.ActorRouteFence
                     * @instance
                     */
                    ActorRouteFence.prototype.targetNodeGeneration = $util.Long ? $util.Long.fromBits(0,0,true) : 0;

                    /**
                     * ActorRouteFence expectedAuthorityOwnerGeneration.
                     * @member {number|Long} expectedAuthorityOwnerGeneration
                     * @memberof zlink.experiment.service.v1.ActorRouteFence
                     * @instance
                     */
                    ActorRouteFence.prototype.expectedAuthorityOwnerGeneration = $util.Long ? $util.Long.fromBits(0,0,true) : 0;

                    /**
                     * ActorRouteFence expectedOwnerLeaseGeneration.
                     * @member {number|Long} expectedOwnerLeaseGeneration
                     * @memberof zlink.experiment.service.v1.ActorRouteFence
                     * @instance
                     */
                    ActorRouteFence.prototype.expectedOwnerLeaseGeneration = $util.Long ? $util.Long.fromBits(0,0,true) : 0;

                    /**
                     * Creates a new ActorRouteFence instance using the specified properties.
                     * @function create
                     * @memberof zlink.experiment.service.v1.ActorRouteFence
                     * @static
                     * @param {zlink.experiment.service.v1.ActorRouteFence.$Properties=} [properties] Properties to set
                     * @returns {zlink.experiment.service.v1.ActorRouteFence} ActorRouteFence instance
                     * @type {{
                     *   (properties: zlink.experiment.service.v1.ActorRouteFence.$Shape): zlink.experiment.service.v1.ActorRouteFence & zlink.experiment.service.v1.ActorRouteFence.$Shape;
                     *   (properties?: zlink.experiment.service.v1.ActorRouteFence.$Properties): zlink.experiment.service.v1.ActorRouteFence;
                     * }}
                     */
                    ActorRouteFence.create = function(properties) {
                        return new ActorRouteFence(properties);
                    };

                    /**
                     * Encodes the specified ActorRouteFence message. Does not implicitly {@link zlink.experiment.service.v1.ActorRouteFence.verify|verify} messages.
                     * @function encode
                     * @memberof zlink.experiment.service.v1.ActorRouteFence
                     * @static
                     * @param {zlink.experiment.service.v1.ActorRouteFence.$Properties} message ActorRouteFence message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    ActorRouteFence.encode = function (message, writer, _depth) {
                        if (!writer)
                            writer = $Writer.create();
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        if (message.targetNodeRid != null && $Object.hasOwnProperty.call(message, "targetNodeRid") && message.targetNodeRid.length)
                            writer.uint32(/* id 2, wireType 2 =*/18).bytes(message.targetNodeRid);
                        if (message.targetNodeGeneration != null && $Object.hasOwnProperty.call(message, "targetNodeGeneration") && (typeof message.targetNodeGeneration === "object" ? message.targetNodeGeneration.low || message.targetNodeGeneration.high : message.targetNodeGeneration !== 0))
                            writer.uint32(/* id 3, wireType 1 =*/25).fixed64(message.targetNodeGeneration);
                        if (message.expectedAuthorityOwnerGeneration != null && $Object.hasOwnProperty.call(message, "expectedAuthorityOwnerGeneration") && (typeof message.expectedAuthorityOwnerGeneration === "object" ? message.expectedAuthorityOwnerGeneration.low || message.expectedAuthorityOwnerGeneration.high : message.expectedAuthorityOwnerGeneration !== 0))
                            writer.uint32(/* id 4, wireType 0 =*/32).uint64(message.expectedAuthorityOwnerGeneration);
                        if (message.expectedOwnerLeaseGeneration != null && $Object.hasOwnProperty.call(message, "expectedOwnerLeaseGeneration") && (typeof message.expectedOwnerLeaseGeneration === "object" ? message.expectedOwnerLeaseGeneration.low || message.expectedOwnerLeaseGeneration.high : message.expectedOwnerLeaseGeneration !== 0))
                            writer.uint32(/* id 5, wireType 0 =*/40).uint64(message.expectedOwnerLeaseGeneration);
                        if (message.actorId != null && $Object.hasOwnProperty.call(message, "actorId") && message.actorId !== "")
                            writer.uint32(/* id 6, wireType 2 =*/50).string(message.actorId);
                        if (message.actorObjectGeneration != null && $Object.hasOwnProperty.call(message, "actorObjectGeneration") && (typeof message.actorObjectGeneration === "object" ? message.actorObjectGeneration.low || message.actorObjectGeneration.high : message.actorObjectGeneration !== 0))
                            writer.uint32(/* id 7, wireType 0 =*/56).uint64(message.actorObjectGeneration);
                        if (message.$unknowns != null && $Object.hasOwnProperty.call(message, "$unknowns"))
                            for (var i = 0; i < message.$unknowns.length; ++i)
                                writer.raw(message.$unknowns[i]);
                        return writer;
                    };

                    /**
                     * Encodes the specified ActorRouteFence message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.ActorRouteFence.verify|verify} messages.
                     * @function encodeDelimited
                     * @memberof zlink.experiment.service.v1.ActorRouteFence
                     * @static
                     * @param {zlink.experiment.service.v1.ActorRouteFence.$Properties} message ActorRouteFence message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    ActorRouteFence.encodeDelimited = function(message, writer) {
                        return this.encode(message, (writer || $Writer.create()).fork()).ldelim();
                    };

                    /**
                     * Decodes an ActorRouteFence message from the specified reader or buffer.
                     * @function decode
                     * @memberof zlink.experiment.service.v1.ActorRouteFence
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @param {number} [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.ActorRouteFence & zlink.experiment.service.v1.ActorRouteFence.$Shape} ActorRouteFence
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    ActorRouteFence.decode = function (reader, length, _end, _depth, _target) {
                        if (!(reader instanceof $Reader))
                            reader = $Reader.create(reader);
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $Reader.recursionLimit)
                            throw $Error("max depth exceeded");
                        var end, message, value;
                        if (length === $undefined)
                            end = reader.len;
                        else {
                            end = reader.pos + length;
                            if (end > reader.len)
                                throw $RangeError("index out of range");
                            length = reader.len;
                            reader.len = end;
                        }
                        message = _target || new $root.zlink.experiment.service.v1.ActorRouteFence();
                        while (reader.pos < end) {
                            var start = reader.pos;
                            var tag = reader.tag();
                            if (tag === _end) {
                                _end = $undefined;
                                break;
                            }
                            var wireType = tag & 7;
                            switch (tag >>>= 3) {
                            case 6: {
                                    if (wireType !== 2)
                                        break;
                                    if ((value = reader.stringVerify()).length)
                                        message.actorId = value;
                                    else
                                        delete message.actorId;
                                    continue;
                                }
                            case 7: {
                                    if (wireType !== 0)
                                        break;
                                    if (typeof (value = reader.uint64()) === "object" ? value.low || value.high : value !== 0)
                                        message.actorObjectGeneration = value;
                                    else
                                        delete message.actorObjectGeneration;
                                    continue;
                                }
                            case 2: {
                                    if (wireType !== 2)
                                        break;
                                    if ((value = reader.bytes()).length)
                                        message.targetNodeRid = value;
                                    else
                                        delete message.targetNodeRid;
                                    continue;
                                }
                            case 3: {
                                    if (wireType !== 1)
                                        break;
                                    if (typeof (value = reader.fixed64()) === "object" ? value.low || value.high : value !== 0)
                                        message.targetNodeGeneration = value;
                                    else
                                        delete message.targetNodeGeneration;
                                    continue;
                                }
                            case 4: {
                                    if (wireType !== 0)
                                        break;
                                    if (typeof (value = reader.uint64()) === "object" ? value.low || value.high : value !== 0)
                                        message.expectedAuthorityOwnerGeneration = value;
                                    else
                                        delete message.expectedAuthorityOwnerGeneration;
                                    continue;
                                }
                            case 5: {
                                    if (wireType !== 0)
                                        break;
                                    if (typeof (value = reader.uint64()) === "object" ? value.low || value.high : value !== 0)
                                        message.expectedOwnerLeaseGeneration = value;
                                    else
                                        delete message.expectedOwnerLeaseGeneration;
                                    continue;
                                }
                            }
                            reader.skipType(wireType, _depth, tag);
                            if (!reader.discardUnknown) {
                                $util.makeProp(message, "$unknowns", false);
                                (message.$unknowns || (message.$unknowns = [])).push(reader.raw(start, reader.pos));
                            }
                        }
                        if (length !== $undefined) {
                            if (reader.pos !== end)
                                throw $RangeError("index out of range");
                            reader.len = length;
                        }
                        if (_end !== $undefined)
                            throw $Error("missing end group");
                        return message;
                    };

                    /**
                     * Decodes an ActorRouteFence message from the specified reader or buffer, length delimited.
                     * @function decodeDelimited
                     * @memberof zlink.experiment.service.v1.ActorRouteFence
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.ActorRouteFence & zlink.experiment.service.v1.ActorRouteFence.$Shape} ActorRouteFence
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    ActorRouteFence.decodeDelimited = function(reader) {
                        if (!(reader instanceof $Reader))
                            reader = new $Reader(reader);
                        return this.decode(reader, reader.size());
                    };

                    /**
                     * Verifies an ActorRouteFence message.
                     * @function verify
                     * @memberof zlink.experiment.service.v1.ActorRouteFence
                     * @static
                     * @param {Object.<string,*>} message Plain object to verify
                     * @returns {string|null} `null` if valid, otherwise the reason why it is not
                     */
                    ActorRouteFence.verify = function (message, _depth) {
                        if (typeof message !== "object" || message === null)
                            return "object expected";
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            return "max depth exceeded";
                        if (message.actorId != null && $Object.hasOwnProperty.call(message, "actorId"))
                            if (!$util.isString(message.actorId))
                                return "actorId: string expected";
                        if (message.actorObjectGeneration != null && $Object.hasOwnProperty.call(message, "actorObjectGeneration"))
                            if (!$util.isInteger(message.actorObjectGeneration) && !(message.actorObjectGeneration && $util.isInteger(message.actorObjectGeneration.low) && $util.isInteger(message.actorObjectGeneration.high)))
                                return "actorObjectGeneration: integer|Long expected";
                        if (message.targetNodeRid != null && $Object.hasOwnProperty.call(message, "targetNodeRid"))
                            if (!(message.targetNodeRid && typeof message.targetNodeRid.length === "number" || $util.isString(message.targetNodeRid)))
                                return "targetNodeRid: buffer expected";
                        if (message.targetNodeGeneration != null && $Object.hasOwnProperty.call(message, "targetNodeGeneration"))
                            if (!$util.isInteger(message.targetNodeGeneration) && !(message.targetNodeGeneration && $util.isInteger(message.targetNodeGeneration.low) && $util.isInteger(message.targetNodeGeneration.high)))
                                return "targetNodeGeneration: integer|Long expected";
                        if (message.expectedAuthorityOwnerGeneration != null && $Object.hasOwnProperty.call(message, "expectedAuthorityOwnerGeneration"))
                            if (!$util.isInteger(message.expectedAuthorityOwnerGeneration) && !(message.expectedAuthorityOwnerGeneration && $util.isInteger(message.expectedAuthorityOwnerGeneration.low) && $util.isInteger(message.expectedAuthorityOwnerGeneration.high)))
                                return "expectedAuthorityOwnerGeneration: integer|Long expected";
                        if (message.expectedOwnerLeaseGeneration != null && $Object.hasOwnProperty.call(message, "expectedOwnerLeaseGeneration"))
                            if (!$util.isInteger(message.expectedOwnerLeaseGeneration) && !(message.expectedOwnerLeaseGeneration && $util.isInteger(message.expectedOwnerLeaseGeneration.low) && $util.isInteger(message.expectedOwnerLeaseGeneration.high)))
                                return "expectedOwnerLeaseGeneration: integer|Long expected";
                        return null;
                    };

                    /**
                     * Creates an ActorRouteFence message from a plain object. Also converts values to their respective internal types.
                     * @function fromObject
                     * @memberof zlink.experiment.service.v1.ActorRouteFence
                     * @static
                     * @param {Object.<string,*>} object Plain object
                     * @returns {zlink.experiment.service.v1.ActorRouteFence} ActorRouteFence
                     */
                    ActorRouteFence.fromObject = function (object, _depth) {
                        if (object instanceof $root.zlink.experiment.service.v1.ActorRouteFence)
                            return object;
                        if (!$util.isObject(object))
                            throw $TypeError(".zlink.experiment.service.v1.ActorRouteFence: object expected");
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var message = new $root.zlink.experiment.service.v1.ActorRouteFence();
                        if (object.actorId != null)
                            if (typeof object.actorId !== "string" || object.actorId.length)
                                message.actorId = $String(object.actorId);
                        if (object.actorObjectGeneration != null)
                            if (typeof object.actorObjectGeneration === "object" ? object.actorObjectGeneration.low || object.actorObjectGeneration.high : $Number(object.actorObjectGeneration) !== 0)
                                if ($util.Long)
                                    message.actorObjectGeneration = $util.Long.fromValue(object.actorObjectGeneration, true);
                                else if (typeof object.actorObjectGeneration === "string")
                                    message.actorObjectGeneration = $parseInt(object.actorObjectGeneration, 10);
                                else if (typeof object.actorObjectGeneration === "number")
                                    message.actorObjectGeneration = object.actorObjectGeneration;
                                else if (typeof object.actorObjectGeneration === "object")
                                    message.actorObjectGeneration = new $util.LongBits(object.actorObjectGeneration.low >>> 0, object.actorObjectGeneration.high >>> 0).toNumber(true);
                        if (object.targetNodeRid != null)
                            if (object.targetNodeRid.length)
                                if (typeof object.targetNodeRid === "string")
                                    $util.base64.decode(object.targetNodeRid, message.targetNodeRid = $util.newBuffer($util.base64.length(object.targetNodeRid)), 0);
                                else if (object.targetNodeRid.length >= 0)
                                    message.targetNodeRid = object.targetNodeRid;
                        if (object.targetNodeGeneration != null)
                            if (typeof object.targetNodeGeneration === "object" ? object.targetNodeGeneration.low || object.targetNodeGeneration.high : $Number(object.targetNodeGeneration) !== 0)
                                if ($util.Long)
                                    message.targetNodeGeneration = $util.Long.fromValue(object.targetNodeGeneration, true);
                                else if (typeof object.targetNodeGeneration === "string")
                                    message.targetNodeGeneration = $parseInt(object.targetNodeGeneration, 10);
                                else if (typeof object.targetNodeGeneration === "number")
                                    message.targetNodeGeneration = object.targetNodeGeneration;
                                else if (typeof object.targetNodeGeneration === "object")
                                    message.targetNodeGeneration = new $util.LongBits(object.targetNodeGeneration.low >>> 0, object.targetNodeGeneration.high >>> 0).toNumber(true);
                        if (object.expectedAuthorityOwnerGeneration != null)
                            if (typeof object.expectedAuthorityOwnerGeneration === "object" ? object.expectedAuthorityOwnerGeneration.low || object.expectedAuthorityOwnerGeneration.high : $Number(object.expectedAuthorityOwnerGeneration) !== 0)
                                if ($util.Long)
                                    message.expectedAuthorityOwnerGeneration = $util.Long.fromValue(object.expectedAuthorityOwnerGeneration, true);
                                else if (typeof object.expectedAuthorityOwnerGeneration === "string")
                                    message.expectedAuthorityOwnerGeneration = $parseInt(object.expectedAuthorityOwnerGeneration, 10);
                                else if (typeof object.expectedAuthorityOwnerGeneration === "number")
                                    message.expectedAuthorityOwnerGeneration = object.expectedAuthorityOwnerGeneration;
                                else if (typeof object.expectedAuthorityOwnerGeneration === "object")
                                    message.expectedAuthorityOwnerGeneration = new $util.LongBits(object.expectedAuthorityOwnerGeneration.low >>> 0, object.expectedAuthorityOwnerGeneration.high >>> 0).toNumber(true);
                        if (object.expectedOwnerLeaseGeneration != null)
                            if (typeof object.expectedOwnerLeaseGeneration === "object" ? object.expectedOwnerLeaseGeneration.low || object.expectedOwnerLeaseGeneration.high : $Number(object.expectedOwnerLeaseGeneration) !== 0)
                                if ($util.Long)
                                    message.expectedOwnerLeaseGeneration = $util.Long.fromValue(object.expectedOwnerLeaseGeneration, true);
                                else if (typeof object.expectedOwnerLeaseGeneration === "string")
                                    message.expectedOwnerLeaseGeneration = $parseInt(object.expectedOwnerLeaseGeneration, 10);
                                else if (typeof object.expectedOwnerLeaseGeneration === "number")
                                    message.expectedOwnerLeaseGeneration = object.expectedOwnerLeaseGeneration;
                                else if (typeof object.expectedOwnerLeaseGeneration === "object")
                                    message.expectedOwnerLeaseGeneration = new $util.LongBits(object.expectedOwnerLeaseGeneration.low >>> 0, object.expectedOwnerLeaseGeneration.high >>> 0).toNumber(true);
                        return message;
                    };

                    /**
                     * Creates a plain object from an ActorRouteFence message. Also converts values to other types if specified.
                     * @function toObject
                     * @memberof zlink.experiment.service.v1.ActorRouteFence
                     * @static
                     * @param {zlink.experiment.service.v1.ActorRouteFence} message ActorRouteFence
                     * @param {$protobuf.IConversionOptions} [options] Conversion options
                     * @returns {Object.<string,*>} Plain object
                     */
                    ActorRouteFence.toObject = function (message, options, _depth) {
                        if (!options)
                            options = {};
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var object = {};
                        if (options.defaults) {
                            if (options.bytes === $String)
                                object.targetNodeRid = "";
                            else {
                                object.targetNodeRid = [];
                                if (options.bytes !== $Array)
                                    object.targetNodeRid = $util.newBuffer(object.targetNodeRid);
                            }
                            if ($util.Long) {
                                var long = new $util.Long(0, 0, true);
                                object.targetNodeGeneration = options.longs === $String ? long.toString() : options.longs === $Number ? long.toNumber() : typeof $BigInt !== "undefined" && options.longs === $BigInt ? long.toBigInt() : long;
                            } else
                                object.targetNodeGeneration = options.longs === $String ? "0" : typeof $BigInt !== "undefined" && options.longs === $BigInt ? $BigInt("0") : 0;
                            if ($util.Long) {
                                var long = new $util.Long(0, 0, true);
                                object.expectedAuthorityOwnerGeneration = options.longs === $String ? long.toString() : options.longs === $Number ? long.toNumber() : typeof $BigInt !== "undefined" && options.longs === $BigInt ? long.toBigInt() : long;
                            } else
                                object.expectedAuthorityOwnerGeneration = options.longs === $String ? "0" : typeof $BigInt !== "undefined" && options.longs === $BigInt ? $BigInt("0") : 0;
                            if ($util.Long) {
                                var long = new $util.Long(0, 0, true);
                                object.expectedOwnerLeaseGeneration = options.longs === $String ? long.toString() : options.longs === $Number ? long.toNumber() : typeof $BigInt !== "undefined" && options.longs === $BigInt ? long.toBigInt() : long;
                            } else
                                object.expectedOwnerLeaseGeneration = options.longs === $String ? "0" : typeof $BigInt !== "undefined" && options.longs === $BigInt ? $BigInt("0") : 0;
                            object.actorId = "";
                            if ($util.Long) {
                                var long = new $util.Long(0, 0, true);
                                object.actorObjectGeneration = options.longs === $String ? long.toString() : options.longs === $Number ? long.toNumber() : typeof $BigInt !== "undefined" && options.longs === $BigInt ? long.toBigInt() : long;
                            } else
                                object.actorObjectGeneration = options.longs === $String ? "0" : typeof $BigInt !== "undefined" && options.longs === $BigInt ? $BigInt("0") : 0;
                        }
                        if (message.targetNodeRid != null && $Object.hasOwnProperty.call(message, "targetNodeRid"))
                            object.targetNodeRid = options.bytes === $String ? $util.base64.encode(message.targetNodeRid, 0, message.targetNodeRid.length) : options.bytes === $Array ? $Array.prototype.slice.call(message.targetNodeRid) : message.targetNodeRid;
                        if (message.targetNodeGeneration != null && $Object.hasOwnProperty.call(message, "targetNodeGeneration"))
                            if (typeof $BigInt !== "undefined" && options.longs === $BigInt)
                                object.targetNodeGeneration = typeof message.targetNodeGeneration === "number" ? $BigInt(message.targetNodeGeneration) : $util.Long.fromBits(message.targetNodeGeneration.low >>> 0, message.targetNodeGeneration.high >>> 0, true).toBigInt();
                            else if (typeof message.targetNodeGeneration === "number")
                                object.targetNodeGeneration = options.longs === $String ? $String(message.targetNodeGeneration) : message.targetNodeGeneration;
                            else
                                object.targetNodeGeneration = options.longs === $String ? $util.Long.prototype.toString.call(message.targetNodeGeneration) : options.longs === $Number ? new $util.LongBits(message.targetNodeGeneration.low >>> 0, message.targetNodeGeneration.high >>> 0).toNumber(true) : message.targetNodeGeneration;
                        if (message.expectedAuthorityOwnerGeneration != null && $Object.hasOwnProperty.call(message, "expectedAuthorityOwnerGeneration"))
                            if (typeof $BigInt !== "undefined" && options.longs === $BigInt)
                                object.expectedAuthorityOwnerGeneration = typeof message.expectedAuthorityOwnerGeneration === "number" ? $BigInt(message.expectedAuthorityOwnerGeneration) : $util.Long.fromBits(message.expectedAuthorityOwnerGeneration.low >>> 0, message.expectedAuthorityOwnerGeneration.high >>> 0, true).toBigInt();
                            else if (typeof message.expectedAuthorityOwnerGeneration === "number")
                                object.expectedAuthorityOwnerGeneration = options.longs === $String ? $String(message.expectedAuthorityOwnerGeneration) : message.expectedAuthorityOwnerGeneration;
                            else
                                object.expectedAuthorityOwnerGeneration = options.longs === $String ? $util.Long.prototype.toString.call(message.expectedAuthorityOwnerGeneration) : options.longs === $Number ? new $util.LongBits(message.expectedAuthorityOwnerGeneration.low >>> 0, message.expectedAuthorityOwnerGeneration.high >>> 0).toNumber(true) : message.expectedAuthorityOwnerGeneration;
                        if (message.expectedOwnerLeaseGeneration != null && $Object.hasOwnProperty.call(message, "expectedOwnerLeaseGeneration"))
                            if (typeof $BigInt !== "undefined" && options.longs === $BigInt)
                                object.expectedOwnerLeaseGeneration = typeof message.expectedOwnerLeaseGeneration === "number" ? $BigInt(message.expectedOwnerLeaseGeneration) : $util.Long.fromBits(message.expectedOwnerLeaseGeneration.low >>> 0, message.expectedOwnerLeaseGeneration.high >>> 0, true).toBigInt();
                            else if (typeof message.expectedOwnerLeaseGeneration === "number")
                                object.expectedOwnerLeaseGeneration = options.longs === $String ? $String(message.expectedOwnerLeaseGeneration) : message.expectedOwnerLeaseGeneration;
                            else
                                object.expectedOwnerLeaseGeneration = options.longs === $String ? $util.Long.prototype.toString.call(message.expectedOwnerLeaseGeneration) : options.longs === $Number ? new $util.LongBits(message.expectedOwnerLeaseGeneration.low >>> 0, message.expectedOwnerLeaseGeneration.high >>> 0).toNumber(true) : message.expectedOwnerLeaseGeneration;
                        if (message.actorId != null && $Object.hasOwnProperty.call(message, "actorId"))
                            object.actorId = message.actorId;
                        if (message.actorObjectGeneration != null && $Object.hasOwnProperty.call(message, "actorObjectGeneration"))
                            if (typeof $BigInt !== "undefined" && options.longs === $BigInt)
                                object.actorObjectGeneration = typeof message.actorObjectGeneration === "number" ? $BigInt(message.actorObjectGeneration) : $util.Long.fromBits(message.actorObjectGeneration.low >>> 0, message.actorObjectGeneration.high >>> 0, true).toBigInt();
                            else if (typeof message.actorObjectGeneration === "number")
                                object.actorObjectGeneration = options.longs === $String ? $String(message.actorObjectGeneration) : message.actorObjectGeneration;
                            else
                                object.actorObjectGeneration = options.longs === $String ? $util.Long.prototype.toString.call(message.actorObjectGeneration) : options.longs === $Number ? new $util.LongBits(message.actorObjectGeneration.low >>> 0, message.actorObjectGeneration.high >>> 0).toNumber(true) : message.actorObjectGeneration;
                        return object;
                    };

                    /**
                     * Converts this ActorRouteFence to JSON.
                     * @function toJSON
                     * @memberof zlink.experiment.service.v1.ActorRouteFence
                     * @instance
                     * @returns {Object.<string,*>} JSON object
                     */
                    ActorRouteFence.prototype.toJSON = function() {
                        return ActorRouteFence.toObject(this, $protobuf.util.toJSONOptions);
                    };

                    /**
                     * Gets the type url for ActorRouteFence
                     * @function getTypeUrl
                     * @memberof zlink.experiment.service.v1.ActorRouteFence
                     * @static
                     * @param {string} [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns {string} The type url
                     */
                    ActorRouteFence.getTypeUrl = function(prefix) {
                        if (prefix === $undefined)
                            prefix = "type.googleapis.com";
                        return prefix + "/zlink.experiment.service.v1.ActorRouteFence";
                    };

                    return ActorRouteFence;
                })();

                v1.SpotRouteFence = (function() {

                    /**
                     * Properties of a SpotRouteFence.
                     * @typedef {Object} zlink.experiment.service.v1.SpotRouteFence.$Properties
                     * @property {string|null} [spotId] SpotRouteFence spotId
                     * @property {number|Long|null} [spotObjectGeneration] SpotRouteFence spotObjectGeneration
                     * @property {Uint8Array|null} [targetNodeRid] SpotRouteFence targetNodeRid
                     * @property {number|Long|null} [targetNodeGeneration] SpotRouteFence targetNodeGeneration
                     * @property {number|Long|null} [expectedAuthorityOwnerGeneration] SpotRouteFence expectedAuthorityOwnerGeneration
                     * @property {number|Long|null} [expectedOwnerLeaseGeneration] SpotRouteFence expectedOwnerLeaseGeneration
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */

                    /**
                     * Properties of a SpotRouteFence.
                     * @memberof zlink.experiment.service.v1
                     * @interface ISpotRouteFence
                     * @augments zlink.experiment.service.v1.SpotRouteFence.$Properties
                     * @deprecated Use zlink.experiment.service.v1.SpotRouteFence.$Properties instead.
                     */

                    /**
                     * Shape of a SpotRouteFence.
                     * @typedef {zlink.experiment.service.v1.SpotRouteFence.$Properties} zlink.experiment.service.v1.SpotRouteFence.$Shape
                     */

                    /**
                     * Constructs a new SpotRouteFence.
                     * @memberof zlink.experiment.service.v1
                     * @classdesc Represents a SpotRouteFence.
                     * @constructor
                     * @param {zlink.experiment.service.v1.SpotRouteFence.$Properties=} [properties] Properties to set
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */
                    var SpotRouteFence = function (properties) {
                        if (properties)
                            for (var keys = $Object.keys(properties), i = 0; i < keys.length; ++i)
                                if (properties[keys[i]] != null && keys[i] !== "__proto__")
                                    this[keys[i]] = properties[keys[i]];
                    };

                    /**
                     * SpotRouteFence spotId.
                     * @member {string} spotId
                     * @memberof zlink.experiment.service.v1.SpotRouteFence
                     * @instance
                     */
                    SpotRouteFence.prototype.spotId = "";

                    /**
                     * SpotRouteFence spotObjectGeneration.
                     * @member {number|Long} spotObjectGeneration
                     * @memberof zlink.experiment.service.v1.SpotRouteFence
                     * @instance
                     */
                    SpotRouteFence.prototype.spotObjectGeneration = $util.Long ? $util.Long.fromBits(0,0,true) : 0;

                    /**
                     * SpotRouteFence targetNodeRid.
                     * @member {Uint8Array} targetNodeRid
                     * @memberof zlink.experiment.service.v1.SpotRouteFence
                     * @instance
                     */
                    SpotRouteFence.prototype.targetNodeRid = $util.newBuffer([]);

                    /**
                     * SpotRouteFence targetNodeGeneration.
                     * @member {number|Long} targetNodeGeneration
                     * @memberof zlink.experiment.service.v1.SpotRouteFence
                     * @instance
                     */
                    SpotRouteFence.prototype.targetNodeGeneration = $util.Long ? $util.Long.fromBits(0,0,true) : 0;

                    /**
                     * SpotRouteFence expectedAuthorityOwnerGeneration.
                     * @member {number|Long} expectedAuthorityOwnerGeneration
                     * @memberof zlink.experiment.service.v1.SpotRouteFence
                     * @instance
                     */
                    SpotRouteFence.prototype.expectedAuthorityOwnerGeneration = $util.Long ? $util.Long.fromBits(0,0,true) : 0;

                    /**
                     * SpotRouteFence expectedOwnerLeaseGeneration.
                     * @member {number|Long} expectedOwnerLeaseGeneration
                     * @memberof zlink.experiment.service.v1.SpotRouteFence
                     * @instance
                     */
                    SpotRouteFence.prototype.expectedOwnerLeaseGeneration = $util.Long ? $util.Long.fromBits(0,0,true) : 0;

                    /**
                     * Creates a new SpotRouteFence instance using the specified properties.
                     * @function create
                     * @memberof zlink.experiment.service.v1.SpotRouteFence
                     * @static
                     * @param {zlink.experiment.service.v1.SpotRouteFence.$Properties=} [properties] Properties to set
                     * @returns {zlink.experiment.service.v1.SpotRouteFence} SpotRouteFence instance
                     * @type {{
                     *   (properties: zlink.experiment.service.v1.SpotRouteFence.$Shape): zlink.experiment.service.v1.SpotRouteFence & zlink.experiment.service.v1.SpotRouteFence.$Shape;
                     *   (properties?: zlink.experiment.service.v1.SpotRouteFence.$Properties): zlink.experiment.service.v1.SpotRouteFence;
                     * }}
                     */
                    SpotRouteFence.create = function(properties) {
                        return new SpotRouteFence(properties);
                    };

                    /**
                     * Encodes the specified SpotRouteFence message. Does not implicitly {@link zlink.experiment.service.v1.SpotRouteFence.verify|verify} messages.
                     * @function encode
                     * @memberof zlink.experiment.service.v1.SpotRouteFence
                     * @static
                     * @param {zlink.experiment.service.v1.SpotRouteFence.$Properties} message SpotRouteFence message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    SpotRouteFence.encode = function (message, writer, _depth) {
                        if (!writer)
                            writer = $Writer.create();
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        if (message.targetNodeRid != null && $Object.hasOwnProperty.call(message, "targetNodeRid") && message.targetNodeRid.length)
                            writer.uint32(/* id 2, wireType 2 =*/18).bytes(message.targetNodeRid);
                        if (message.targetNodeGeneration != null && $Object.hasOwnProperty.call(message, "targetNodeGeneration") && (typeof message.targetNodeGeneration === "object" ? message.targetNodeGeneration.low || message.targetNodeGeneration.high : message.targetNodeGeneration !== 0))
                            writer.uint32(/* id 3, wireType 1 =*/25).fixed64(message.targetNodeGeneration);
                        if (message.expectedAuthorityOwnerGeneration != null && $Object.hasOwnProperty.call(message, "expectedAuthorityOwnerGeneration") && (typeof message.expectedAuthorityOwnerGeneration === "object" ? message.expectedAuthorityOwnerGeneration.low || message.expectedAuthorityOwnerGeneration.high : message.expectedAuthorityOwnerGeneration !== 0))
                            writer.uint32(/* id 4, wireType 0 =*/32).uint64(message.expectedAuthorityOwnerGeneration);
                        if (message.expectedOwnerLeaseGeneration != null && $Object.hasOwnProperty.call(message, "expectedOwnerLeaseGeneration") && (typeof message.expectedOwnerLeaseGeneration === "object" ? message.expectedOwnerLeaseGeneration.low || message.expectedOwnerLeaseGeneration.high : message.expectedOwnerLeaseGeneration !== 0))
                            writer.uint32(/* id 5, wireType 0 =*/40).uint64(message.expectedOwnerLeaseGeneration);
                        if (message.spotId != null && $Object.hasOwnProperty.call(message, "spotId") && message.spotId !== "")
                            writer.uint32(/* id 6, wireType 2 =*/50).string(message.spotId);
                        if (message.spotObjectGeneration != null && $Object.hasOwnProperty.call(message, "spotObjectGeneration") && (typeof message.spotObjectGeneration === "object" ? message.spotObjectGeneration.low || message.spotObjectGeneration.high : message.spotObjectGeneration !== 0))
                            writer.uint32(/* id 7, wireType 0 =*/56).uint64(message.spotObjectGeneration);
                        if (message.$unknowns != null && $Object.hasOwnProperty.call(message, "$unknowns"))
                            for (var i = 0; i < message.$unknowns.length; ++i)
                                writer.raw(message.$unknowns[i]);
                        return writer;
                    };

                    /**
                     * Encodes the specified SpotRouteFence message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.SpotRouteFence.verify|verify} messages.
                     * @function encodeDelimited
                     * @memberof zlink.experiment.service.v1.SpotRouteFence
                     * @static
                     * @param {zlink.experiment.service.v1.SpotRouteFence.$Properties} message SpotRouteFence message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    SpotRouteFence.encodeDelimited = function(message, writer) {
                        return this.encode(message, (writer || $Writer.create()).fork()).ldelim();
                    };

                    /**
                     * Decodes a SpotRouteFence message from the specified reader or buffer.
                     * @function decode
                     * @memberof zlink.experiment.service.v1.SpotRouteFence
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @param {number} [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.SpotRouteFence & zlink.experiment.service.v1.SpotRouteFence.$Shape} SpotRouteFence
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    SpotRouteFence.decode = function (reader, length, _end, _depth, _target) {
                        if (!(reader instanceof $Reader))
                            reader = $Reader.create(reader);
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $Reader.recursionLimit)
                            throw $Error("max depth exceeded");
                        var end, message, value;
                        if (length === $undefined)
                            end = reader.len;
                        else {
                            end = reader.pos + length;
                            if (end > reader.len)
                                throw $RangeError("index out of range");
                            length = reader.len;
                            reader.len = end;
                        }
                        message = _target || new $root.zlink.experiment.service.v1.SpotRouteFence();
                        while (reader.pos < end) {
                            var start = reader.pos;
                            var tag = reader.tag();
                            if (tag === _end) {
                                _end = $undefined;
                                break;
                            }
                            var wireType = tag & 7;
                            switch (tag >>>= 3) {
                            case 6: {
                                    if (wireType !== 2)
                                        break;
                                    if ((value = reader.stringVerify()).length)
                                        message.spotId = value;
                                    else
                                        delete message.spotId;
                                    continue;
                                }
                            case 7: {
                                    if (wireType !== 0)
                                        break;
                                    if (typeof (value = reader.uint64()) === "object" ? value.low || value.high : value !== 0)
                                        message.spotObjectGeneration = value;
                                    else
                                        delete message.spotObjectGeneration;
                                    continue;
                                }
                            case 2: {
                                    if (wireType !== 2)
                                        break;
                                    if ((value = reader.bytes()).length)
                                        message.targetNodeRid = value;
                                    else
                                        delete message.targetNodeRid;
                                    continue;
                                }
                            case 3: {
                                    if (wireType !== 1)
                                        break;
                                    if (typeof (value = reader.fixed64()) === "object" ? value.low || value.high : value !== 0)
                                        message.targetNodeGeneration = value;
                                    else
                                        delete message.targetNodeGeneration;
                                    continue;
                                }
                            case 4: {
                                    if (wireType !== 0)
                                        break;
                                    if (typeof (value = reader.uint64()) === "object" ? value.low || value.high : value !== 0)
                                        message.expectedAuthorityOwnerGeneration = value;
                                    else
                                        delete message.expectedAuthorityOwnerGeneration;
                                    continue;
                                }
                            case 5: {
                                    if (wireType !== 0)
                                        break;
                                    if (typeof (value = reader.uint64()) === "object" ? value.low || value.high : value !== 0)
                                        message.expectedOwnerLeaseGeneration = value;
                                    else
                                        delete message.expectedOwnerLeaseGeneration;
                                    continue;
                                }
                            }
                            reader.skipType(wireType, _depth, tag);
                            if (!reader.discardUnknown) {
                                $util.makeProp(message, "$unknowns", false);
                                (message.$unknowns || (message.$unknowns = [])).push(reader.raw(start, reader.pos));
                            }
                        }
                        if (length !== $undefined) {
                            if (reader.pos !== end)
                                throw $RangeError("index out of range");
                            reader.len = length;
                        }
                        if (_end !== $undefined)
                            throw $Error("missing end group");
                        return message;
                    };

                    /**
                     * Decodes a SpotRouteFence message from the specified reader or buffer, length delimited.
                     * @function decodeDelimited
                     * @memberof zlink.experiment.service.v1.SpotRouteFence
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.SpotRouteFence & zlink.experiment.service.v1.SpotRouteFence.$Shape} SpotRouteFence
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    SpotRouteFence.decodeDelimited = function(reader) {
                        if (!(reader instanceof $Reader))
                            reader = new $Reader(reader);
                        return this.decode(reader, reader.size());
                    };

                    /**
                     * Verifies a SpotRouteFence message.
                     * @function verify
                     * @memberof zlink.experiment.service.v1.SpotRouteFence
                     * @static
                     * @param {Object.<string,*>} message Plain object to verify
                     * @returns {string|null} `null` if valid, otherwise the reason why it is not
                     */
                    SpotRouteFence.verify = function (message, _depth) {
                        if (typeof message !== "object" || message === null)
                            return "object expected";
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            return "max depth exceeded";
                        if (message.spotId != null && $Object.hasOwnProperty.call(message, "spotId"))
                            if (!$util.isString(message.spotId))
                                return "spotId: string expected";
                        if (message.spotObjectGeneration != null && $Object.hasOwnProperty.call(message, "spotObjectGeneration"))
                            if (!$util.isInteger(message.spotObjectGeneration) && !(message.spotObjectGeneration && $util.isInteger(message.spotObjectGeneration.low) && $util.isInteger(message.spotObjectGeneration.high)))
                                return "spotObjectGeneration: integer|Long expected";
                        if (message.targetNodeRid != null && $Object.hasOwnProperty.call(message, "targetNodeRid"))
                            if (!(message.targetNodeRid && typeof message.targetNodeRid.length === "number" || $util.isString(message.targetNodeRid)))
                                return "targetNodeRid: buffer expected";
                        if (message.targetNodeGeneration != null && $Object.hasOwnProperty.call(message, "targetNodeGeneration"))
                            if (!$util.isInteger(message.targetNodeGeneration) && !(message.targetNodeGeneration && $util.isInteger(message.targetNodeGeneration.low) && $util.isInteger(message.targetNodeGeneration.high)))
                                return "targetNodeGeneration: integer|Long expected";
                        if (message.expectedAuthorityOwnerGeneration != null && $Object.hasOwnProperty.call(message, "expectedAuthorityOwnerGeneration"))
                            if (!$util.isInteger(message.expectedAuthorityOwnerGeneration) && !(message.expectedAuthorityOwnerGeneration && $util.isInteger(message.expectedAuthorityOwnerGeneration.low) && $util.isInteger(message.expectedAuthorityOwnerGeneration.high)))
                                return "expectedAuthorityOwnerGeneration: integer|Long expected";
                        if (message.expectedOwnerLeaseGeneration != null && $Object.hasOwnProperty.call(message, "expectedOwnerLeaseGeneration"))
                            if (!$util.isInteger(message.expectedOwnerLeaseGeneration) && !(message.expectedOwnerLeaseGeneration && $util.isInteger(message.expectedOwnerLeaseGeneration.low) && $util.isInteger(message.expectedOwnerLeaseGeneration.high)))
                                return "expectedOwnerLeaseGeneration: integer|Long expected";
                        return null;
                    };

                    /**
                     * Creates a SpotRouteFence message from a plain object. Also converts values to their respective internal types.
                     * @function fromObject
                     * @memberof zlink.experiment.service.v1.SpotRouteFence
                     * @static
                     * @param {Object.<string,*>} object Plain object
                     * @returns {zlink.experiment.service.v1.SpotRouteFence} SpotRouteFence
                     */
                    SpotRouteFence.fromObject = function (object, _depth) {
                        if (object instanceof $root.zlink.experiment.service.v1.SpotRouteFence)
                            return object;
                        if (!$util.isObject(object))
                            throw $TypeError(".zlink.experiment.service.v1.SpotRouteFence: object expected");
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var message = new $root.zlink.experiment.service.v1.SpotRouteFence();
                        if (object.spotId != null)
                            if (typeof object.spotId !== "string" || object.spotId.length)
                                message.spotId = $String(object.spotId);
                        if (object.spotObjectGeneration != null)
                            if (typeof object.spotObjectGeneration === "object" ? object.spotObjectGeneration.low || object.spotObjectGeneration.high : $Number(object.spotObjectGeneration) !== 0)
                                if ($util.Long)
                                    message.spotObjectGeneration = $util.Long.fromValue(object.spotObjectGeneration, true);
                                else if (typeof object.spotObjectGeneration === "string")
                                    message.spotObjectGeneration = $parseInt(object.spotObjectGeneration, 10);
                                else if (typeof object.spotObjectGeneration === "number")
                                    message.spotObjectGeneration = object.spotObjectGeneration;
                                else if (typeof object.spotObjectGeneration === "object")
                                    message.spotObjectGeneration = new $util.LongBits(object.spotObjectGeneration.low >>> 0, object.spotObjectGeneration.high >>> 0).toNumber(true);
                        if (object.targetNodeRid != null)
                            if (object.targetNodeRid.length)
                                if (typeof object.targetNodeRid === "string")
                                    $util.base64.decode(object.targetNodeRid, message.targetNodeRid = $util.newBuffer($util.base64.length(object.targetNodeRid)), 0);
                                else if (object.targetNodeRid.length >= 0)
                                    message.targetNodeRid = object.targetNodeRid;
                        if (object.targetNodeGeneration != null)
                            if (typeof object.targetNodeGeneration === "object" ? object.targetNodeGeneration.low || object.targetNodeGeneration.high : $Number(object.targetNodeGeneration) !== 0)
                                if ($util.Long)
                                    message.targetNodeGeneration = $util.Long.fromValue(object.targetNodeGeneration, true);
                                else if (typeof object.targetNodeGeneration === "string")
                                    message.targetNodeGeneration = $parseInt(object.targetNodeGeneration, 10);
                                else if (typeof object.targetNodeGeneration === "number")
                                    message.targetNodeGeneration = object.targetNodeGeneration;
                                else if (typeof object.targetNodeGeneration === "object")
                                    message.targetNodeGeneration = new $util.LongBits(object.targetNodeGeneration.low >>> 0, object.targetNodeGeneration.high >>> 0).toNumber(true);
                        if (object.expectedAuthorityOwnerGeneration != null)
                            if (typeof object.expectedAuthorityOwnerGeneration === "object" ? object.expectedAuthorityOwnerGeneration.low || object.expectedAuthorityOwnerGeneration.high : $Number(object.expectedAuthorityOwnerGeneration) !== 0)
                                if ($util.Long)
                                    message.expectedAuthorityOwnerGeneration = $util.Long.fromValue(object.expectedAuthorityOwnerGeneration, true);
                                else if (typeof object.expectedAuthorityOwnerGeneration === "string")
                                    message.expectedAuthorityOwnerGeneration = $parseInt(object.expectedAuthorityOwnerGeneration, 10);
                                else if (typeof object.expectedAuthorityOwnerGeneration === "number")
                                    message.expectedAuthorityOwnerGeneration = object.expectedAuthorityOwnerGeneration;
                                else if (typeof object.expectedAuthorityOwnerGeneration === "object")
                                    message.expectedAuthorityOwnerGeneration = new $util.LongBits(object.expectedAuthorityOwnerGeneration.low >>> 0, object.expectedAuthorityOwnerGeneration.high >>> 0).toNumber(true);
                        if (object.expectedOwnerLeaseGeneration != null)
                            if (typeof object.expectedOwnerLeaseGeneration === "object" ? object.expectedOwnerLeaseGeneration.low || object.expectedOwnerLeaseGeneration.high : $Number(object.expectedOwnerLeaseGeneration) !== 0)
                                if ($util.Long)
                                    message.expectedOwnerLeaseGeneration = $util.Long.fromValue(object.expectedOwnerLeaseGeneration, true);
                                else if (typeof object.expectedOwnerLeaseGeneration === "string")
                                    message.expectedOwnerLeaseGeneration = $parseInt(object.expectedOwnerLeaseGeneration, 10);
                                else if (typeof object.expectedOwnerLeaseGeneration === "number")
                                    message.expectedOwnerLeaseGeneration = object.expectedOwnerLeaseGeneration;
                                else if (typeof object.expectedOwnerLeaseGeneration === "object")
                                    message.expectedOwnerLeaseGeneration = new $util.LongBits(object.expectedOwnerLeaseGeneration.low >>> 0, object.expectedOwnerLeaseGeneration.high >>> 0).toNumber(true);
                        return message;
                    };

                    /**
                     * Creates a plain object from a SpotRouteFence message. Also converts values to other types if specified.
                     * @function toObject
                     * @memberof zlink.experiment.service.v1.SpotRouteFence
                     * @static
                     * @param {zlink.experiment.service.v1.SpotRouteFence} message SpotRouteFence
                     * @param {$protobuf.IConversionOptions} [options] Conversion options
                     * @returns {Object.<string,*>} Plain object
                     */
                    SpotRouteFence.toObject = function (message, options, _depth) {
                        if (!options)
                            options = {};
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var object = {};
                        if (options.defaults) {
                            if (options.bytes === $String)
                                object.targetNodeRid = "";
                            else {
                                object.targetNodeRid = [];
                                if (options.bytes !== $Array)
                                    object.targetNodeRid = $util.newBuffer(object.targetNodeRid);
                            }
                            if ($util.Long) {
                                var long = new $util.Long(0, 0, true);
                                object.targetNodeGeneration = options.longs === $String ? long.toString() : options.longs === $Number ? long.toNumber() : typeof $BigInt !== "undefined" && options.longs === $BigInt ? long.toBigInt() : long;
                            } else
                                object.targetNodeGeneration = options.longs === $String ? "0" : typeof $BigInt !== "undefined" && options.longs === $BigInt ? $BigInt("0") : 0;
                            if ($util.Long) {
                                var long = new $util.Long(0, 0, true);
                                object.expectedAuthorityOwnerGeneration = options.longs === $String ? long.toString() : options.longs === $Number ? long.toNumber() : typeof $BigInt !== "undefined" && options.longs === $BigInt ? long.toBigInt() : long;
                            } else
                                object.expectedAuthorityOwnerGeneration = options.longs === $String ? "0" : typeof $BigInt !== "undefined" && options.longs === $BigInt ? $BigInt("0") : 0;
                            if ($util.Long) {
                                var long = new $util.Long(0, 0, true);
                                object.expectedOwnerLeaseGeneration = options.longs === $String ? long.toString() : options.longs === $Number ? long.toNumber() : typeof $BigInt !== "undefined" && options.longs === $BigInt ? long.toBigInt() : long;
                            } else
                                object.expectedOwnerLeaseGeneration = options.longs === $String ? "0" : typeof $BigInt !== "undefined" && options.longs === $BigInt ? $BigInt("0") : 0;
                            object.spotId = "";
                            if ($util.Long) {
                                var long = new $util.Long(0, 0, true);
                                object.spotObjectGeneration = options.longs === $String ? long.toString() : options.longs === $Number ? long.toNumber() : typeof $BigInt !== "undefined" && options.longs === $BigInt ? long.toBigInt() : long;
                            } else
                                object.spotObjectGeneration = options.longs === $String ? "0" : typeof $BigInt !== "undefined" && options.longs === $BigInt ? $BigInt("0") : 0;
                        }
                        if (message.targetNodeRid != null && $Object.hasOwnProperty.call(message, "targetNodeRid"))
                            object.targetNodeRid = options.bytes === $String ? $util.base64.encode(message.targetNodeRid, 0, message.targetNodeRid.length) : options.bytes === $Array ? $Array.prototype.slice.call(message.targetNodeRid) : message.targetNodeRid;
                        if (message.targetNodeGeneration != null && $Object.hasOwnProperty.call(message, "targetNodeGeneration"))
                            if (typeof $BigInt !== "undefined" && options.longs === $BigInt)
                                object.targetNodeGeneration = typeof message.targetNodeGeneration === "number" ? $BigInt(message.targetNodeGeneration) : $util.Long.fromBits(message.targetNodeGeneration.low >>> 0, message.targetNodeGeneration.high >>> 0, true).toBigInt();
                            else if (typeof message.targetNodeGeneration === "number")
                                object.targetNodeGeneration = options.longs === $String ? $String(message.targetNodeGeneration) : message.targetNodeGeneration;
                            else
                                object.targetNodeGeneration = options.longs === $String ? $util.Long.prototype.toString.call(message.targetNodeGeneration) : options.longs === $Number ? new $util.LongBits(message.targetNodeGeneration.low >>> 0, message.targetNodeGeneration.high >>> 0).toNumber(true) : message.targetNodeGeneration;
                        if (message.expectedAuthorityOwnerGeneration != null && $Object.hasOwnProperty.call(message, "expectedAuthorityOwnerGeneration"))
                            if (typeof $BigInt !== "undefined" && options.longs === $BigInt)
                                object.expectedAuthorityOwnerGeneration = typeof message.expectedAuthorityOwnerGeneration === "number" ? $BigInt(message.expectedAuthorityOwnerGeneration) : $util.Long.fromBits(message.expectedAuthorityOwnerGeneration.low >>> 0, message.expectedAuthorityOwnerGeneration.high >>> 0, true).toBigInt();
                            else if (typeof message.expectedAuthorityOwnerGeneration === "number")
                                object.expectedAuthorityOwnerGeneration = options.longs === $String ? $String(message.expectedAuthorityOwnerGeneration) : message.expectedAuthorityOwnerGeneration;
                            else
                                object.expectedAuthorityOwnerGeneration = options.longs === $String ? $util.Long.prototype.toString.call(message.expectedAuthorityOwnerGeneration) : options.longs === $Number ? new $util.LongBits(message.expectedAuthorityOwnerGeneration.low >>> 0, message.expectedAuthorityOwnerGeneration.high >>> 0).toNumber(true) : message.expectedAuthorityOwnerGeneration;
                        if (message.expectedOwnerLeaseGeneration != null && $Object.hasOwnProperty.call(message, "expectedOwnerLeaseGeneration"))
                            if (typeof $BigInt !== "undefined" && options.longs === $BigInt)
                                object.expectedOwnerLeaseGeneration = typeof message.expectedOwnerLeaseGeneration === "number" ? $BigInt(message.expectedOwnerLeaseGeneration) : $util.Long.fromBits(message.expectedOwnerLeaseGeneration.low >>> 0, message.expectedOwnerLeaseGeneration.high >>> 0, true).toBigInt();
                            else if (typeof message.expectedOwnerLeaseGeneration === "number")
                                object.expectedOwnerLeaseGeneration = options.longs === $String ? $String(message.expectedOwnerLeaseGeneration) : message.expectedOwnerLeaseGeneration;
                            else
                                object.expectedOwnerLeaseGeneration = options.longs === $String ? $util.Long.prototype.toString.call(message.expectedOwnerLeaseGeneration) : options.longs === $Number ? new $util.LongBits(message.expectedOwnerLeaseGeneration.low >>> 0, message.expectedOwnerLeaseGeneration.high >>> 0).toNumber(true) : message.expectedOwnerLeaseGeneration;
                        if (message.spotId != null && $Object.hasOwnProperty.call(message, "spotId"))
                            object.spotId = message.spotId;
                        if (message.spotObjectGeneration != null && $Object.hasOwnProperty.call(message, "spotObjectGeneration"))
                            if (typeof $BigInt !== "undefined" && options.longs === $BigInt)
                                object.spotObjectGeneration = typeof message.spotObjectGeneration === "number" ? $BigInt(message.spotObjectGeneration) : $util.Long.fromBits(message.spotObjectGeneration.low >>> 0, message.spotObjectGeneration.high >>> 0, true).toBigInt();
                            else if (typeof message.spotObjectGeneration === "number")
                                object.spotObjectGeneration = options.longs === $String ? $String(message.spotObjectGeneration) : message.spotObjectGeneration;
                            else
                                object.spotObjectGeneration = options.longs === $String ? $util.Long.prototype.toString.call(message.spotObjectGeneration) : options.longs === $Number ? new $util.LongBits(message.spotObjectGeneration.low >>> 0, message.spotObjectGeneration.high >>> 0).toNumber(true) : message.spotObjectGeneration;
                        return object;
                    };

                    /**
                     * Converts this SpotRouteFence to JSON.
                     * @function toJSON
                     * @memberof zlink.experiment.service.v1.SpotRouteFence
                     * @instance
                     * @returns {Object.<string,*>} JSON object
                     */
                    SpotRouteFence.prototype.toJSON = function() {
                        return SpotRouteFence.toObject(this, $protobuf.util.toJSONOptions);
                    };

                    /**
                     * Gets the type url for SpotRouteFence
                     * @function getTypeUrl
                     * @memberof zlink.experiment.service.v1.SpotRouteFence
                     * @static
                     * @param {string} [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns {string} The type url
                     */
                    SpotRouteFence.getTypeUrl = function(prefix) {
                        if (prefix === $undefined)
                            prefix = "type.googleapis.com";
                        return prefix + "/zlink.experiment.service.v1.SpotRouteFence";
                    };

                    return SpotRouteFence;
                })();

                v1.ActorJoin = (function() {

                    /**
                     * Properties of an ActorJoin.
                     * @typedef {Object} zlink.experiment.service.v1.ActorJoin.$Properties
                     * @property {number|Long|null} [correlation] ActorJoin correlation
                     * @property {zlink.experiment.service.v1.ActorRouteFence.$Properties|null} [actor] ActorJoin actor
                     * @property {boolean|null} [entry] ActorJoin entry
                     * @property {zlink.experiment.service.v1.SpotRouteFence.$Properties|null} [targetSpot] ActorJoin targetSpot
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */

                    /**
                     * Properties of an ActorJoin.
                     * @memberof zlink.experiment.service.v1
                     * @interface IActorJoin
                     * @augments zlink.experiment.service.v1.ActorJoin.$Properties
                     * @deprecated Use zlink.experiment.service.v1.ActorJoin.$Properties instead.
                     */

                    /**
                     * Shape of an ActorJoin.
                     * @typedef {zlink.experiment.service.v1.ActorJoin.$Properties} zlink.experiment.service.v1.ActorJoin.$Shape
                     */

                    /**
                     * Constructs a new ActorJoin.
                     * @memberof zlink.experiment.service.v1
                     * @classdesc Represents an ActorJoin.
                     * @constructor
                     * @param {zlink.experiment.service.v1.ActorJoin.$Properties=} [properties] Properties to set
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */
                    var ActorJoin = function (properties) {
                        if (properties)
                            for (var keys = $Object.keys(properties), i = 0; i < keys.length; ++i)
                                if (properties[keys[i]] != null && keys[i] !== "__proto__")
                                    this[keys[i]] = properties[keys[i]];
                    };

                    /**
                     * ActorJoin correlation.
                     * @member {number|Long} correlation
                     * @memberof zlink.experiment.service.v1.ActorJoin
                     * @instance
                     */
                    ActorJoin.prototype.correlation = $util.Long ? $util.Long.fromBits(0,0,true) : 0;

                    /**
                     * ActorJoin actor.
                     * @member {zlink.experiment.service.v1.ActorRouteFence.$Properties|null|undefined} actor
                     * @memberof zlink.experiment.service.v1.ActorJoin
                     * @instance
                     */
                    ActorJoin.prototype.actor = null;

                    /**
                     * ActorJoin entry.
                     * @member {boolean|null|undefined} entry
                     * @memberof zlink.experiment.service.v1.ActorJoin
                     * @instance
                     */
                    ActorJoin.prototype.entry = null;

                    /**
                     * ActorJoin targetSpot.
                     * @member {zlink.experiment.service.v1.SpotRouteFence.$Properties|null|undefined} targetSpot
                     * @memberof zlink.experiment.service.v1.ActorJoin
                     * @instance
                     */
                    ActorJoin.prototype.targetSpot = null;

                    // OneOf field names bound to virtual getters and setters
                    var $oneOfFields;

                    // Virtual OneOf for proto3 optional field
                    $Object.defineProperty(ActorJoin.prototype, "_entry", {
                        get: $util.oneOfGetter($oneOfFields = ["entry"]),
                        set: $util.oneOfSetter($oneOfFields)
                    });

                    /**
                     * Creates a new ActorJoin instance using the specified properties.
                     * @function create
                     * @memberof zlink.experiment.service.v1.ActorJoin
                     * @static
                     * @param {zlink.experiment.service.v1.ActorJoin.$Properties=} [properties] Properties to set
                     * @returns {zlink.experiment.service.v1.ActorJoin} ActorJoin instance
                     * @type {{
                     *   (properties: zlink.experiment.service.v1.ActorJoin.$Shape): zlink.experiment.service.v1.ActorJoin & zlink.experiment.service.v1.ActorJoin.$Shape;
                     *   (properties?: zlink.experiment.service.v1.ActorJoin.$Properties): zlink.experiment.service.v1.ActorJoin;
                     * }}
                     */
                    ActorJoin.create = function(properties) {
                        return new ActorJoin(properties);
                    };

                    /**
                     * Encodes the specified ActorJoin message. Does not implicitly {@link zlink.experiment.service.v1.ActorJoin.verify|verify} messages.
                     * @function encode
                     * @memberof zlink.experiment.service.v1.ActorJoin
                     * @static
                     * @param {zlink.experiment.service.v1.ActorJoin.$Properties} message ActorJoin message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    ActorJoin.encode = function (message, writer, _depth) {
                        if (!writer)
                            writer = $Writer.create();
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        if (message.correlation != null && $Object.hasOwnProperty.call(message, "correlation") && (typeof message.correlation === "object" ? message.correlation.low || message.correlation.high : message.correlation !== 0))
                            writer.uint32(/* id 1, wireType 0 =*/8).uint64(message.correlation);
                        if (message.actor != null && $Object.hasOwnProperty.call(message, "actor"))
                            $root.zlink.experiment.service.v1.ActorRouteFence.encode(message.actor, writer.uint32(/* id 2, wireType 2 =*/18).fork(), _depth + 1).ldelim();
                        if (message.entry != null && $Object.hasOwnProperty.call(message, "entry"))
                            writer.uint32(/* id 3, wireType 0 =*/24).bool(message.entry);
                        if (message.targetSpot != null && $Object.hasOwnProperty.call(message, "targetSpot"))
                            $root.zlink.experiment.service.v1.SpotRouteFence.encode(message.targetSpot, writer.uint32(/* id 4, wireType 2 =*/34).fork(), _depth + 1).ldelim();
                        if (message.$unknowns != null && $Object.hasOwnProperty.call(message, "$unknowns"))
                            for (var i = 0; i < message.$unknowns.length; ++i)
                                writer.raw(message.$unknowns[i]);
                        return writer;
                    };

                    /**
                     * Encodes the specified ActorJoin message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.ActorJoin.verify|verify} messages.
                     * @function encodeDelimited
                     * @memberof zlink.experiment.service.v1.ActorJoin
                     * @static
                     * @param {zlink.experiment.service.v1.ActorJoin.$Properties} message ActorJoin message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    ActorJoin.encodeDelimited = function(message, writer) {
                        return this.encode(message, (writer || $Writer.create()).fork()).ldelim();
                    };

                    /**
                     * Decodes an ActorJoin message from the specified reader or buffer.
                     * @function decode
                     * @memberof zlink.experiment.service.v1.ActorJoin
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @param {number} [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.ActorJoin & zlink.experiment.service.v1.ActorJoin.$Shape} ActorJoin
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    ActorJoin.decode = function (reader, length, _end, _depth, _target) {
                        if (!(reader instanceof $Reader))
                            reader = $Reader.create(reader);
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $Reader.recursionLimit)
                            throw $Error("max depth exceeded");
                        var end, message, value;
                        if (length === $undefined)
                            end = reader.len;
                        else {
                            end = reader.pos + length;
                            if (end > reader.len)
                                throw $RangeError("index out of range");
                            length = reader.len;
                            reader.len = end;
                        }
                        message = _target || new $root.zlink.experiment.service.v1.ActorJoin();
                        while (reader.pos < end) {
                            var start = reader.pos;
                            var tag = reader.tag();
                            if (tag === _end) {
                                _end = $undefined;
                                break;
                            }
                            var wireType = tag & 7;
                            switch (tag >>>= 3) {
                            case 1: {
                                    if (wireType !== 0)
                                        break;
                                    if (typeof (value = reader.uint64()) === "object" ? value.low || value.high : value !== 0)
                                        message.correlation = value;
                                    else
                                        delete message.correlation;
                                    continue;
                                }
                            case 2: {
                                    if (wireType !== 2)
                                        break;
                                    message.actor = $root.zlink.experiment.service.v1.ActorRouteFence.decode(reader, reader.size(), $undefined, _depth + 1, message.actor);
                                    continue;
                                }
                            case 3: {
                                    if (wireType !== 0)
                                        break;
                                    message.entry = reader.bool();
                                    message._entry = "entry";
                                    continue;
                                }
                            case 4: {
                                    if (wireType !== 2)
                                        break;
                                    message.targetSpot = $root.zlink.experiment.service.v1.SpotRouteFence.decode(reader, reader.size(), $undefined, _depth + 1, message.targetSpot);
                                    continue;
                                }
                            }
                            reader.skipType(wireType, _depth, tag);
                            if (!reader.discardUnknown) {
                                $util.makeProp(message, "$unknowns", false);
                                (message.$unknowns || (message.$unknowns = [])).push(reader.raw(start, reader.pos));
                            }
                        }
                        if (length !== $undefined) {
                            if (reader.pos !== end)
                                throw $RangeError("index out of range");
                            reader.len = length;
                        }
                        if (_end !== $undefined)
                            throw $Error("missing end group");
                        return message;
                    };

                    /**
                     * Decodes an ActorJoin message from the specified reader or buffer, length delimited.
                     * @function decodeDelimited
                     * @memberof zlink.experiment.service.v1.ActorJoin
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.ActorJoin & zlink.experiment.service.v1.ActorJoin.$Shape} ActorJoin
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    ActorJoin.decodeDelimited = function(reader) {
                        if (!(reader instanceof $Reader))
                            reader = new $Reader(reader);
                        return this.decode(reader, reader.size());
                    };

                    /**
                     * Verifies an ActorJoin message.
                     * @function verify
                     * @memberof zlink.experiment.service.v1.ActorJoin
                     * @static
                     * @param {Object.<string,*>} message Plain object to verify
                     * @returns {string|null} `null` if valid, otherwise the reason why it is not
                     */
                    ActorJoin.verify = function (message, _depth) {
                        if (typeof message !== "object" || message === null)
                            return "object expected";
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            return "max depth exceeded";
                        var properties = {};
                        if (message.correlation != null && $Object.hasOwnProperty.call(message, "correlation"))
                            if (!$util.isInteger(message.correlation) && !(message.correlation && $util.isInteger(message.correlation.low) && $util.isInteger(message.correlation.high)))
                                return "correlation: integer|Long expected";
                        if (message.actor != null && $Object.hasOwnProperty.call(message, "actor")) {
                            var error = $root.zlink.experiment.service.v1.ActorRouteFence.verify(message.actor, _depth + 1);
                            if (error)
                                return "actor." + error;
                        }
                        if (message.entry != null && $Object.hasOwnProperty.call(message, "entry")) {
                            properties._entry = 1;
                            if (typeof message.entry !== "boolean")
                                return "entry: boolean expected";
                        }
                        if (message.targetSpot != null && $Object.hasOwnProperty.call(message, "targetSpot")) {
                            var error = $root.zlink.experiment.service.v1.SpotRouteFence.verify(message.targetSpot, _depth + 1);
                            if (error)
                                return "targetSpot." + error;
                        }
                        return null;
                    };

                    /**
                     * Creates an ActorJoin message from a plain object. Also converts values to their respective internal types.
                     * @function fromObject
                     * @memberof zlink.experiment.service.v1.ActorJoin
                     * @static
                     * @param {Object.<string,*>} object Plain object
                     * @returns {zlink.experiment.service.v1.ActorJoin} ActorJoin
                     */
                    ActorJoin.fromObject = function (object, _depth) {
                        if (object instanceof $root.zlink.experiment.service.v1.ActorJoin)
                            return object;
                        if (!$util.isObject(object))
                            throw $TypeError(".zlink.experiment.service.v1.ActorJoin: object expected");
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var message = new $root.zlink.experiment.service.v1.ActorJoin();
                        if (object.correlation != null)
                            if (typeof object.correlation === "object" ? object.correlation.low || object.correlation.high : $Number(object.correlation) !== 0)
                                if ($util.Long)
                                    message.correlation = $util.Long.fromValue(object.correlation, true);
                                else if (typeof object.correlation === "string")
                                    message.correlation = $parseInt(object.correlation, 10);
                                else if (typeof object.correlation === "number")
                                    message.correlation = object.correlation;
                                else if (typeof object.correlation === "object")
                                    message.correlation = new $util.LongBits(object.correlation.low >>> 0, object.correlation.high >>> 0).toNumber(true);
                        if (object.actor != null) {
                            if (!$util.isObject(object.actor))
                                throw $TypeError(".zlink.experiment.service.v1.ActorJoin.actor: object expected");
                            message.actor = $root.zlink.experiment.service.v1.ActorRouteFence.fromObject(object.actor, _depth + 1);
                        }
                        if (object.entry != null)
                            message.entry = $Boolean(object.entry);
                        if (object.targetSpot != null) {
                            if (!$util.isObject(object.targetSpot))
                                throw $TypeError(".zlink.experiment.service.v1.ActorJoin.targetSpot: object expected");
                            message.targetSpot = $root.zlink.experiment.service.v1.SpotRouteFence.fromObject(object.targetSpot, _depth + 1);
                        }
                        return message;
                    };

                    /**
                     * Creates a plain object from an ActorJoin message. Also converts values to other types if specified.
                     * @function toObject
                     * @memberof zlink.experiment.service.v1.ActorJoin
                     * @static
                     * @param {zlink.experiment.service.v1.ActorJoin} message ActorJoin
                     * @param {$protobuf.IConversionOptions} [options] Conversion options
                     * @returns {Object.<string,*>} Plain object
                     */
                    ActorJoin.toObject = function (message, options, _depth) {
                        if (!options)
                            options = {};
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var object = {};
                        if (options.defaults) {
                            if ($util.Long) {
                                var long = new $util.Long(0, 0, true);
                                object.correlation = options.longs === $String ? long.toString() : options.longs === $Number ? long.toNumber() : typeof $BigInt !== "undefined" && options.longs === $BigInt ? long.toBigInt() : long;
                            } else
                                object.correlation = options.longs === $String ? "0" : typeof $BigInt !== "undefined" && options.longs === $BigInt ? $BigInt("0") : 0;
                            object.actor = null;
                            object.targetSpot = null;
                        }
                        if (message.correlation != null && $Object.hasOwnProperty.call(message, "correlation"))
                            if (typeof $BigInt !== "undefined" && options.longs === $BigInt)
                                object.correlation = typeof message.correlation === "number" ? $BigInt(message.correlation) : $util.Long.fromBits(message.correlation.low >>> 0, message.correlation.high >>> 0, true).toBigInt();
                            else if (typeof message.correlation === "number")
                                object.correlation = options.longs === $String ? $String(message.correlation) : message.correlation;
                            else
                                object.correlation = options.longs === $String ? $util.Long.prototype.toString.call(message.correlation) : options.longs === $Number ? new $util.LongBits(message.correlation.low >>> 0, message.correlation.high >>> 0).toNumber(true) : message.correlation;
                        if (message.actor != null && $Object.hasOwnProperty.call(message, "actor"))
                            object.actor = $root.zlink.experiment.service.v1.ActorRouteFence.toObject(message.actor, options, _depth + 1);
                        if (message.entry != null && $Object.hasOwnProperty.call(message, "entry"))
                            object.entry = message.entry;
                        if (message.targetSpot != null && $Object.hasOwnProperty.call(message, "targetSpot"))
                            object.targetSpot = $root.zlink.experiment.service.v1.SpotRouteFence.toObject(message.targetSpot, options, _depth + 1);
                        return object;
                    };

                    /**
                     * Converts this ActorJoin to JSON.
                     * @function toJSON
                     * @memberof zlink.experiment.service.v1.ActorJoin
                     * @instance
                     * @returns {Object.<string,*>} JSON object
                     */
                    ActorJoin.prototype.toJSON = function() {
                        return ActorJoin.toObject(this, $protobuf.util.toJSONOptions);
                    };

                    /**
                     * Gets the type url for ActorJoin
                     * @function getTypeUrl
                     * @memberof zlink.experiment.service.v1.ActorJoin
                     * @static
                     * @param {string} [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns {string} The type url
                     */
                    ActorJoin.getTypeUrl = function(prefix) {
                        if (prefix === $undefined)
                            prefix = "type.googleapis.com";
                        return prefix + "/zlink.experiment.service.v1.ActorJoin";
                    };

                    return ActorJoin;
                })();

                v1.RelocationId = (function() {

                    /**
                     * Properties of a RelocationId.
                     * @typedef {Object} zlink.experiment.service.v1.RelocationId.$Properties
                     * @property {number|Long|null} [high] RelocationId high
                     * @property {number|Long|null} [low] RelocationId low
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */

                    /**
                     * Properties of a RelocationId.
                     * @memberof zlink.experiment.service.v1
                     * @interface IRelocationId
                     * @augments zlink.experiment.service.v1.RelocationId.$Properties
                     * @deprecated Use zlink.experiment.service.v1.RelocationId.$Properties instead.
                     */

                    /**
                     * Shape of a RelocationId.
                     * @typedef {zlink.experiment.service.v1.RelocationId.$Properties} zlink.experiment.service.v1.RelocationId.$Shape
                     */

                    /**
                     * Constructs a new RelocationId.
                     * @memberof zlink.experiment.service.v1
                     * @classdesc Represents a RelocationId.
                     * @constructor
                     * @param {zlink.experiment.service.v1.RelocationId.$Properties=} [properties] Properties to set
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */
                    var RelocationId = function (properties) {
                        if (properties)
                            for (var keys = $Object.keys(properties), i = 0; i < keys.length; ++i)
                                if (properties[keys[i]] != null && keys[i] !== "__proto__")
                                    this[keys[i]] = properties[keys[i]];
                    };

                    /**
                     * RelocationId high.
                     * @member {number|Long|null|undefined} high
                     * @memberof zlink.experiment.service.v1.RelocationId
                     * @instance
                     */
                    RelocationId.prototype.high = null;

                    /**
                     * RelocationId low.
                     * @member {number|Long|null|undefined} low
                     * @memberof zlink.experiment.service.v1.RelocationId
                     * @instance
                     */
                    RelocationId.prototype.low = null;

                    // OneOf field names bound to virtual getters and setters
                    var $oneOfFields;

                    // Virtual OneOf for proto3 optional field
                    $Object.defineProperty(RelocationId.prototype, "_high", {
                        get: $util.oneOfGetter($oneOfFields = ["high"]),
                        set: $util.oneOfSetter($oneOfFields)
                    });

                    // Virtual OneOf for proto3 optional field
                    $Object.defineProperty(RelocationId.prototype, "_low", {
                        get: $util.oneOfGetter($oneOfFields = ["low"]),
                        set: $util.oneOfSetter($oneOfFields)
                    });

                    /**
                     * Creates a new RelocationId instance using the specified properties.
                     * @function create
                     * @memberof zlink.experiment.service.v1.RelocationId
                     * @static
                     * @param {zlink.experiment.service.v1.RelocationId.$Properties=} [properties] Properties to set
                     * @returns {zlink.experiment.service.v1.RelocationId} RelocationId instance
                     * @type {{
                     *   (properties: zlink.experiment.service.v1.RelocationId.$Shape): zlink.experiment.service.v1.RelocationId & zlink.experiment.service.v1.RelocationId.$Shape;
                     *   (properties?: zlink.experiment.service.v1.RelocationId.$Properties): zlink.experiment.service.v1.RelocationId;
                     * }}
                     */
                    RelocationId.create = function(properties) {
                        return new RelocationId(properties);
                    };

                    /**
                     * Encodes the specified RelocationId message. Does not implicitly {@link zlink.experiment.service.v1.RelocationId.verify|verify} messages.
                     * @function encode
                     * @memberof zlink.experiment.service.v1.RelocationId
                     * @static
                     * @param {zlink.experiment.service.v1.RelocationId.$Properties} message RelocationId message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    RelocationId.encode = function (message, writer, _depth) {
                        if (!writer)
                            writer = $Writer.create();
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        if (message.high != null && $Object.hasOwnProperty.call(message, "high"))
                            writer.uint32(/* id 1, wireType 1 =*/9).fixed64(message.high);
                        if (message.low != null && $Object.hasOwnProperty.call(message, "low"))
                            writer.uint32(/* id 2, wireType 1 =*/17).fixed64(message.low);
                        if (message.$unknowns != null && $Object.hasOwnProperty.call(message, "$unknowns"))
                            for (var i = 0; i < message.$unknowns.length; ++i)
                                writer.raw(message.$unknowns[i]);
                        return writer;
                    };

                    /**
                     * Encodes the specified RelocationId message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.RelocationId.verify|verify} messages.
                     * @function encodeDelimited
                     * @memberof zlink.experiment.service.v1.RelocationId
                     * @static
                     * @param {zlink.experiment.service.v1.RelocationId.$Properties} message RelocationId message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    RelocationId.encodeDelimited = function(message, writer) {
                        return this.encode(message, (writer || $Writer.create()).fork()).ldelim();
                    };

                    /**
                     * Decodes a RelocationId message from the specified reader or buffer.
                     * @function decode
                     * @memberof zlink.experiment.service.v1.RelocationId
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @param {number} [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.RelocationId & zlink.experiment.service.v1.RelocationId.$Shape} RelocationId
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    RelocationId.decode = function (reader, length, _end, _depth, _target) {
                        if (!(reader instanceof $Reader))
                            reader = $Reader.create(reader);
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $Reader.recursionLimit)
                            throw $Error("max depth exceeded");
                        var end, message;
                        if (length === $undefined)
                            end = reader.len;
                        else {
                            end = reader.pos + length;
                            if (end > reader.len)
                                throw $RangeError("index out of range");
                            length = reader.len;
                            reader.len = end;
                        }
                        message = _target || new $root.zlink.experiment.service.v1.RelocationId();
                        while (reader.pos < end) {
                            var start = reader.pos;
                            var tag = reader.tag();
                            if (tag === _end) {
                                _end = $undefined;
                                break;
                            }
                            var wireType = tag & 7;
                            switch (tag >>>= 3) {
                            case 1: {
                                    if (wireType !== 1)
                                        break;
                                    message.high = reader.fixed64();
                                    message._high = "high";
                                    continue;
                                }
                            case 2: {
                                    if (wireType !== 1)
                                        break;
                                    message.low = reader.fixed64();
                                    message._low = "low";
                                    continue;
                                }
                            }
                            reader.skipType(wireType, _depth, tag);
                            if (!reader.discardUnknown) {
                                $util.makeProp(message, "$unknowns", false);
                                (message.$unknowns || (message.$unknowns = [])).push(reader.raw(start, reader.pos));
                            }
                        }
                        if (length !== $undefined) {
                            if (reader.pos !== end)
                                throw $RangeError("index out of range");
                            reader.len = length;
                        }
                        if (_end !== $undefined)
                            throw $Error("missing end group");
                        return message;
                    };

                    /**
                     * Decodes a RelocationId message from the specified reader or buffer, length delimited.
                     * @function decodeDelimited
                     * @memberof zlink.experiment.service.v1.RelocationId
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.RelocationId & zlink.experiment.service.v1.RelocationId.$Shape} RelocationId
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    RelocationId.decodeDelimited = function(reader) {
                        if (!(reader instanceof $Reader))
                            reader = new $Reader(reader);
                        return this.decode(reader, reader.size());
                    };

                    /**
                     * Verifies a RelocationId message.
                     * @function verify
                     * @memberof zlink.experiment.service.v1.RelocationId
                     * @static
                     * @param {Object.<string,*>} message Plain object to verify
                     * @returns {string|null} `null` if valid, otherwise the reason why it is not
                     */
                    RelocationId.verify = function (message, _depth) {
                        if (typeof message !== "object" || message === null)
                            return "object expected";
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            return "max depth exceeded";
                        var properties = {};
                        if (message.high != null && $Object.hasOwnProperty.call(message, "high")) {
                            properties._high = 1;
                            if (!$util.isInteger(message.high) && !(message.high && $util.isInteger(message.high.low) && $util.isInteger(message.high.high)))
                                return "high: integer|Long expected";
                        }
                        if (message.low != null && $Object.hasOwnProperty.call(message, "low")) {
                            properties._low = 1;
                            if (!$util.isInteger(message.low) && !(message.low && $util.isInteger(message.low.low) && $util.isInteger(message.low.high)))
                                return "low: integer|Long expected";
                        }
                        return null;
                    };

                    /**
                     * Creates a RelocationId message from a plain object. Also converts values to their respective internal types.
                     * @function fromObject
                     * @memberof zlink.experiment.service.v1.RelocationId
                     * @static
                     * @param {Object.<string,*>} object Plain object
                     * @returns {zlink.experiment.service.v1.RelocationId} RelocationId
                     */
                    RelocationId.fromObject = function (object, _depth) {
                        if (object instanceof $root.zlink.experiment.service.v1.RelocationId)
                            return object;
                        if (!$util.isObject(object))
                            throw $TypeError(".zlink.experiment.service.v1.RelocationId: object expected");
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var message = new $root.zlink.experiment.service.v1.RelocationId();
                        if (object.high != null)
                            if ($util.Long)
                                message.high = $util.Long.fromValue(object.high, true);
                            else if (typeof object.high === "string")
                                message.high = $parseInt(object.high, 10);
                            else if (typeof object.high === "number")
                                message.high = object.high;
                            else if (typeof object.high === "object")
                                message.high = new $util.LongBits(object.high.low >>> 0, object.high.high >>> 0).toNumber(true);
                        if (object.low != null)
                            if ($util.Long)
                                message.low = $util.Long.fromValue(object.low, true);
                            else if (typeof object.low === "string")
                                message.low = $parseInt(object.low, 10);
                            else if (typeof object.low === "number")
                                message.low = object.low;
                            else if (typeof object.low === "object")
                                message.low = new $util.LongBits(object.low.low >>> 0, object.low.high >>> 0).toNumber(true);
                        return message;
                    };

                    /**
                     * Creates a plain object from a RelocationId message. Also converts values to other types if specified.
                     * @function toObject
                     * @memberof zlink.experiment.service.v1.RelocationId
                     * @static
                     * @param {zlink.experiment.service.v1.RelocationId} message RelocationId
                     * @param {$protobuf.IConversionOptions} [options] Conversion options
                     * @returns {Object.<string,*>} Plain object
                     */
                    RelocationId.toObject = function (message, options, _depth) {
                        if (!options)
                            options = {};
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var object = {};
                        if (message.high != null && $Object.hasOwnProperty.call(message, "high"))
                            if (typeof $BigInt !== "undefined" && options.longs === $BigInt)
                                object.high = typeof message.high === "number" ? $BigInt(message.high) : $util.Long.fromBits(message.high.low >>> 0, message.high.high >>> 0, true).toBigInt();
                            else if (typeof message.high === "number")
                                object.high = options.longs === $String ? $String(message.high) : message.high;
                            else
                                object.high = options.longs === $String ? $util.Long.prototype.toString.call(message.high) : options.longs === $Number ? new $util.LongBits(message.high.low >>> 0, message.high.high >>> 0).toNumber(true) : message.high;
                        if (message.low != null && $Object.hasOwnProperty.call(message, "low"))
                            if (typeof $BigInt !== "undefined" && options.longs === $BigInt)
                                object.low = typeof message.low === "number" ? $BigInt(message.low) : $util.Long.fromBits(message.low.low >>> 0, message.low.high >>> 0, true).toBigInt();
                            else if (typeof message.low === "number")
                                object.low = options.longs === $String ? $String(message.low) : message.low;
                            else
                                object.low = options.longs === $String ? $util.Long.prototype.toString.call(message.low) : options.longs === $Number ? new $util.LongBits(message.low.low >>> 0, message.low.high >>> 0).toNumber(true) : message.low;
                        return object;
                    };

                    /**
                     * Converts this RelocationId to JSON.
                     * @function toJSON
                     * @memberof zlink.experiment.service.v1.RelocationId
                     * @instance
                     * @returns {Object.<string,*>} JSON object
                     */
                    RelocationId.prototype.toJSON = function() {
                        return RelocationId.toObject(this, $protobuf.util.toJSONOptions);
                    };

                    /**
                     * Gets the type url for RelocationId
                     * @function getTypeUrl
                     * @memberof zlink.experiment.service.v1.RelocationId
                     * @static
                     * @param {string} [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns {string} The type url
                     */
                    RelocationId.getTypeUrl = function(prefix) {
                        if (prefix === $undefined)
                            prefix = "type.googleapis.com";
                        return prefix + "/zlink.experiment.service.v1.RelocationId";
                    };

                    return RelocationId;
                })();

                v1.RelocationCoordinatorFence = (function() {

                    /**
                     * Properties of a RelocationCoordinatorFence.
                     * @typedef {Object} zlink.experiment.service.v1.RelocationCoordinatorFence.$Properties
                     * @property {string|null} [coordinatorOwnerId] RelocationCoordinatorFence coordinatorOwnerId
                     * @property {number|Long|null} [coordinatorLeaseGeneration] RelocationCoordinatorFence coordinatorLeaseGeneration
                     * @property {Uint8Array|null} [coordinatorNodeRid] RelocationCoordinatorFence coordinatorNodeRid
                     * @property {number|Long|null} [coordinatorNodeGeneration] RelocationCoordinatorFence coordinatorNodeGeneration
                     * @property {string|null} [expectedAuthorityStoreVersion] RelocationCoordinatorFence expectedAuthorityStoreVersion
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */

                    /**
                     * Properties of a RelocationCoordinatorFence.
                     * @memberof zlink.experiment.service.v1
                     * @interface IRelocationCoordinatorFence
                     * @augments zlink.experiment.service.v1.RelocationCoordinatorFence.$Properties
                     * @deprecated Use zlink.experiment.service.v1.RelocationCoordinatorFence.$Properties instead.
                     */

                    /**
                     * Shape of a RelocationCoordinatorFence.
                     * @typedef {zlink.experiment.service.v1.RelocationCoordinatorFence.$Properties} zlink.experiment.service.v1.RelocationCoordinatorFence.$Shape
                     */

                    /**
                     * Constructs a new RelocationCoordinatorFence.
                     * @memberof zlink.experiment.service.v1
                     * @classdesc Represents a RelocationCoordinatorFence.
                     * @constructor
                     * @param {zlink.experiment.service.v1.RelocationCoordinatorFence.$Properties=} [properties] Properties to set
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */
                    var RelocationCoordinatorFence = function (properties) {
                        if (properties)
                            for (var keys = $Object.keys(properties), i = 0; i < keys.length; ++i)
                                if (properties[keys[i]] != null && keys[i] !== "__proto__")
                                    this[keys[i]] = properties[keys[i]];
                    };

                    /**
                     * RelocationCoordinatorFence coordinatorOwnerId.
                     * @member {string} coordinatorOwnerId
                     * @memberof zlink.experiment.service.v1.RelocationCoordinatorFence
                     * @instance
                     */
                    RelocationCoordinatorFence.prototype.coordinatorOwnerId = "";

                    /**
                     * RelocationCoordinatorFence coordinatorLeaseGeneration.
                     * @member {number|Long} coordinatorLeaseGeneration
                     * @memberof zlink.experiment.service.v1.RelocationCoordinatorFence
                     * @instance
                     */
                    RelocationCoordinatorFence.prototype.coordinatorLeaseGeneration = $util.Long ? $util.Long.fromBits(0,0,true) : 0;

                    /**
                     * RelocationCoordinatorFence coordinatorNodeRid.
                     * @member {Uint8Array} coordinatorNodeRid
                     * @memberof zlink.experiment.service.v1.RelocationCoordinatorFence
                     * @instance
                     */
                    RelocationCoordinatorFence.prototype.coordinatorNodeRid = $util.newBuffer([]);

                    /**
                     * RelocationCoordinatorFence coordinatorNodeGeneration.
                     * @member {number|Long} coordinatorNodeGeneration
                     * @memberof zlink.experiment.service.v1.RelocationCoordinatorFence
                     * @instance
                     */
                    RelocationCoordinatorFence.prototype.coordinatorNodeGeneration = $util.Long ? $util.Long.fromBits(0,0,true) : 0;

                    /**
                     * RelocationCoordinatorFence expectedAuthorityStoreVersion.
                     * @member {string} expectedAuthorityStoreVersion
                     * @memberof zlink.experiment.service.v1.RelocationCoordinatorFence
                     * @instance
                     */
                    RelocationCoordinatorFence.prototype.expectedAuthorityStoreVersion = "";

                    /**
                     * Creates a new RelocationCoordinatorFence instance using the specified properties.
                     * @function create
                     * @memberof zlink.experiment.service.v1.RelocationCoordinatorFence
                     * @static
                     * @param {zlink.experiment.service.v1.RelocationCoordinatorFence.$Properties=} [properties] Properties to set
                     * @returns {zlink.experiment.service.v1.RelocationCoordinatorFence} RelocationCoordinatorFence instance
                     * @type {{
                     *   (properties: zlink.experiment.service.v1.RelocationCoordinatorFence.$Shape): zlink.experiment.service.v1.RelocationCoordinatorFence & zlink.experiment.service.v1.RelocationCoordinatorFence.$Shape;
                     *   (properties?: zlink.experiment.service.v1.RelocationCoordinatorFence.$Properties): zlink.experiment.service.v1.RelocationCoordinatorFence;
                     * }}
                     */
                    RelocationCoordinatorFence.create = function(properties) {
                        return new RelocationCoordinatorFence(properties);
                    };

                    /**
                     * Encodes the specified RelocationCoordinatorFence message. Does not implicitly {@link zlink.experiment.service.v1.RelocationCoordinatorFence.verify|verify} messages.
                     * @function encode
                     * @memberof zlink.experiment.service.v1.RelocationCoordinatorFence
                     * @static
                     * @param {zlink.experiment.service.v1.RelocationCoordinatorFence.$Properties} message RelocationCoordinatorFence message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    RelocationCoordinatorFence.encode = function (message, writer, _depth) {
                        if (!writer)
                            writer = $Writer.create();
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        if (message.coordinatorOwnerId != null && $Object.hasOwnProperty.call(message, "coordinatorOwnerId") && message.coordinatorOwnerId !== "")
                            writer.uint32(/* id 1, wireType 2 =*/10).string(message.coordinatorOwnerId);
                        if (message.coordinatorLeaseGeneration != null && $Object.hasOwnProperty.call(message, "coordinatorLeaseGeneration") && (typeof message.coordinatorLeaseGeneration === "object" ? message.coordinatorLeaseGeneration.low || message.coordinatorLeaseGeneration.high : message.coordinatorLeaseGeneration !== 0))
                            writer.uint32(/* id 2, wireType 0 =*/16).uint64(message.coordinatorLeaseGeneration);
                        if (message.coordinatorNodeRid != null && $Object.hasOwnProperty.call(message, "coordinatorNodeRid") && message.coordinatorNodeRid.length)
                            writer.uint32(/* id 3, wireType 2 =*/26).bytes(message.coordinatorNodeRid);
                        if (message.coordinatorNodeGeneration != null && $Object.hasOwnProperty.call(message, "coordinatorNodeGeneration") && (typeof message.coordinatorNodeGeneration === "object" ? message.coordinatorNodeGeneration.low || message.coordinatorNodeGeneration.high : message.coordinatorNodeGeneration !== 0))
                            writer.uint32(/* id 4, wireType 1 =*/33).fixed64(message.coordinatorNodeGeneration);
                        if (message.expectedAuthorityStoreVersion != null && $Object.hasOwnProperty.call(message, "expectedAuthorityStoreVersion") && message.expectedAuthorityStoreVersion !== "")
                            writer.uint32(/* id 5, wireType 2 =*/42).string(message.expectedAuthorityStoreVersion);
                        if (message.$unknowns != null && $Object.hasOwnProperty.call(message, "$unknowns"))
                            for (var i = 0; i < message.$unknowns.length; ++i)
                                writer.raw(message.$unknowns[i]);
                        return writer;
                    };

                    /**
                     * Encodes the specified RelocationCoordinatorFence message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.RelocationCoordinatorFence.verify|verify} messages.
                     * @function encodeDelimited
                     * @memberof zlink.experiment.service.v1.RelocationCoordinatorFence
                     * @static
                     * @param {zlink.experiment.service.v1.RelocationCoordinatorFence.$Properties} message RelocationCoordinatorFence message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    RelocationCoordinatorFence.encodeDelimited = function(message, writer) {
                        return this.encode(message, (writer || $Writer.create()).fork()).ldelim();
                    };

                    /**
                     * Decodes a RelocationCoordinatorFence message from the specified reader or buffer.
                     * @function decode
                     * @memberof zlink.experiment.service.v1.RelocationCoordinatorFence
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @param {number} [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.RelocationCoordinatorFence & zlink.experiment.service.v1.RelocationCoordinatorFence.$Shape} RelocationCoordinatorFence
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    RelocationCoordinatorFence.decode = function (reader, length, _end, _depth, _target) {
                        if (!(reader instanceof $Reader))
                            reader = $Reader.create(reader);
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $Reader.recursionLimit)
                            throw $Error("max depth exceeded");
                        var end, message, value;
                        if (length === $undefined)
                            end = reader.len;
                        else {
                            end = reader.pos + length;
                            if (end > reader.len)
                                throw $RangeError("index out of range");
                            length = reader.len;
                            reader.len = end;
                        }
                        message = _target || new $root.zlink.experiment.service.v1.RelocationCoordinatorFence();
                        while (reader.pos < end) {
                            var start = reader.pos;
                            var tag = reader.tag();
                            if (tag === _end) {
                                _end = $undefined;
                                break;
                            }
                            var wireType = tag & 7;
                            switch (tag >>>= 3) {
                            case 1: {
                                    if (wireType !== 2)
                                        break;
                                    if ((value = reader.stringVerify()).length)
                                        message.coordinatorOwnerId = value;
                                    else
                                        delete message.coordinatorOwnerId;
                                    continue;
                                }
                            case 2: {
                                    if (wireType !== 0)
                                        break;
                                    if (typeof (value = reader.uint64()) === "object" ? value.low || value.high : value !== 0)
                                        message.coordinatorLeaseGeneration = value;
                                    else
                                        delete message.coordinatorLeaseGeneration;
                                    continue;
                                }
                            case 3: {
                                    if (wireType !== 2)
                                        break;
                                    if ((value = reader.bytes()).length)
                                        message.coordinatorNodeRid = value;
                                    else
                                        delete message.coordinatorNodeRid;
                                    continue;
                                }
                            case 4: {
                                    if (wireType !== 1)
                                        break;
                                    if (typeof (value = reader.fixed64()) === "object" ? value.low || value.high : value !== 0)
                                        message.coordinatorNodeGeneration = value;
                                    else
                                        delete message.coordinatorNodeGeneration;
                                    continue;
                                }
                            case 5: {
                                    if (wireType !== 2)
                                        break;
                                    if ((value = reader.stringVerify()).length)
                                        message.expectedAuthorityStoreVersion = value;
                                    else
                                        delete message.expectedAuthorityStoreVersion;
                                    continue;
                                }
                            }
                            reader.skipType(wireType, _depth, tag);
                            if (!reader.discardUnknown) {
                                $util.makeProp(message, "$unknowns", false);
                                (message.$unknowns || (message.$unknowns = [])).push(reader.raw(start, reader.pos));
                            }
                        }
                        if (length !== $undefined) {
                            if (reader.pos !== end)
                                throw $RangeError("index out of range");
                            reader.len = length;
                        }
                        if (_end !== $undefined)
                            throw $Error("missing end group");
                        return message;
                    };

                    /**
                     * Decodes a RelocationCoordinatorFence message from the specified reader or buffer, length delimited.
                     * @function decodeDelimited
                     * @memberof zlink.experiment.service.v1.RelocationCoordinatorFence
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.RelocationCoordinatorFence & zlink.experiment.service.v1.RelocationCoordinatorFence.$Shape} RelocationCoordinatorFence
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    RelocationCoordinatorFence.decodeDelimited = function(reader) {
                        if (!(reader instanceof $Reader))
                            reader = new $Reader(reader);
                        return this.decode(reader, reader.size());
                    };

                    /**
                     * Verifies a RelocationCoordinatorFence message.
                     * @function verify
                     * @memberof zlink.experiment.service.v1.RelocationCoordinatorFence
                     * @static
                     * @param {Object.<string,*>} message Plain object to verify
                     * @returns {string|null} `null` if valid, otherwise the reason why it is not
                     */
                    RelocationCoordinatorFence.verify = function (message, _depth) {
                        if (typeof message !== "object" || message === null)
                            return "object expected";
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            return "max depth exceeded";
                        if (message.coordinatorOwnerId != null && $Object.hasOwnProperty.call(message, "coordinatorOwnerId"))
                            if (!$util.isString(message.coordinatorOwnerId))
                                return "coordinatorOwnerId: string expected";
                        if (message.coordinatorLeaseGeneration != null && $Object.hasOwnProperty.call(message, "coordinatorLeaseGeneration"))
                            if (!$util.isInteger(message.coordinatorLeaseGeneration) && !(message.coordinatorLeaseGeneration && $util.isInteger(message.coordinatorLeaseGeneration.low) && $util.isInteger(message.coordinatorLeaseGeneration.high)))
                                return "coordinatorLeaseGeneration: integer|Long expected";
                        if (message.coordinatorNodeRid != null && $Object.hasOwnProperty.call(message, "coordinatorNodeRid"))
                            if (!(message.coordinatorNodeRid && typeof message.coordinatorNodeRid.length === "number" || $util.isString(message.coordinatorNodeRid)))
                                return "coordinatorNodeRid: buffer expected";
                        if (message.coordinatorNodeGeneration != null && $Object.hasOwnProperty.call(message, "coordinatorNodeGeneration"))
                            if (!$util.isInteger(message.coordinatorNodeGeneration) && !(message.coordinatorNodeGeneration && $util.isInteger(message.coordinatorNodeGeneration.low) && $util.isInteger(message.coordinatorNodeGeneration.high)))
                                return "coordinatorNodeGeneration: integer|Long expected";
                        if (message.expectedAuthorityStoreVersion != null && $Object.hasOwnProperty.call(message, "expectedAuthorityStoreVersion"))
                            if (!$util.isString(message.expectedAuthorityStoreVersion))
                                return "expectedAuthorityStoreVersion: string expected";
                        return null;
                    };

                    /**
                     * Creates a RelocationCoordinatorFence message from a plain object. Also converts values to their respective internal types.
                     * @function fromObject
                     * @memberof zlink.experiment.service.v1.RelocationCoordinatorFence
                     * @static
                     * @param {Object.<string,*>} object Plain object
                     * @returns {zlink.experiment.service.v1.RelocationCoordinatorFence} RelocationCoordinatorFence
                     */
                    RelocationCoordinatorFence.fromObject = function (object, _depth) {
                        if (object instanceof $root.zlink.experiment.service.v1.RelocationCoordinatorFence)
                            return object;
                        if (!$util.isObject(object))
                            throw $TypeError(".zlink.experiment.service.v1.RelocationCoordinatorFence: object expected");
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var message = new $root.zlink.experiment.service.v1.RelocationCoordinatorFence();
                        if (object.coordinatorOwnerId != null)
                            if (typeof object.coordinatorOwnerId !== "string" || object.coordinatorOwnerId.length)
                                message.coordinatorOwnerId = $String(object.coordinatorOwnerId);
                        if (object.coordinatorLeaseGeneration != null)
                            if (typeof object.coordinatorLeaseGeneration === "object" ? object.coordinatorLeaseGeneration.low || object.coordinatorLeaseGeneration.high : $Number(object.coordinatorLeaseGeneration) !== 0)
                                if ($util.Long)
                                    message.coordinatorLeaseGeneration = $util.Long.fromValue(object.coordinatorLeaseGeneration, true);
                                else if (typeof object.coordinatorLeaseGeneration === "string")
                                    message.coordinatorLeaseGeneration = $parseInt(object.coordinatorLeaseGeneration, 10);
                                else if (typeof object.coordinatorLeaseGeneration === "number")
                                    message.coordinatorLeaseGeneration = object.coordinatorLeaseGeneration;
                                else if (typeof object.coordinatorLeaseGeneration === "object")
                                    message.coordinatorLeaseGeneration = new $util.LongBits(object.coordinatorLeaseGeneration.low >>> 0, object.coordinatorLeaseGeneration.high >>> 0).toNumber(true);
                        if (object.coordinatorNodeRid != null)
                            if (object.coordinatorNodeRid.length)
                                if (typeof object.coordinatorNodeRid === "string")
                                    $util.base64.decode(object.coordinatorNodeRid, message.coordinatorNodeRid = $util.newBuffer($util.base64.length(object.coordinatorNodeRid)), 0);
                                else if (object.coordinatorNodeRid.length >= 0)
                                    message.coordinatorNodeRid = object.coordinatorNodeRid;
                        if (object.coordinatorNodeGeneration != null)
                            if (typeof object.coordinatorNodeGeneration === "object" ? object.coordinatorNodeGeneration.low || object.coordinatorNodeGeneration.high : $Number(object.coordinatorNodeGeneration) !== 0)
                                if ($util.Long)
                                    message.coordinatorNodeGeneration = $util.Long.fromValue(object.coordinatorNodeGeneration, true);
                                else if (typeof object.coordinatorNodeGeneration === "string")
                                    message.coordinatorNodeGeneration = $parseInt(object.coordinatorNodeGeneration, 10);
                                else if (typeof object.coordinatorNodeGeneration === "number")
                                    message.coordinatorNodeGeneration = object.coordinatorNodeGeneration;
                                else if (typeof object.coordinatorNodeGeneration === "object")
                                    message.coordinatorNodeGeneration = new $util.LongBits(object.coordinatorNodeGeneration.low >>> 0, object.coordinatorNodeGeneration.high >>> 0).toNumber(true);
                        if (object.expectedAuthorityStoreVersion != null)
                            if (typeof object.expectedAuthorityStoreVersion !== "string" || object.expectedAuthorityStoreVersion.length)
                                message.expectedAuthorityStoreVersion = $String(object.expectedAuthorityStoreVersion);
                        return message;
                    };

                    /**
                     * Creates a plain object from a RelocationCoordinatorFence message. Also converts values to other types if specified.
                     * @function toObject
                     * @memberof zlink.experiment.service.v1.RelocationCoordinatorFence
                     * @static
                     * @param {zlink.experiment.service.v1.RelocationCoordinatorFence} message RelocationCoordinatorFence
                     * @param {$protobuf.IConversionOptions} [options] Conversion options
                     * @returns {Object.<string,*>} Plain object
                     */
                    RelocationCoordinatorFence.toObject = function (message, options, _depth) {
                        if (!options)
                            options = {};
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var object = {};
                        if (options.defaults) {
                            object.coordinatorOwnerId = "";
                            if ($util.Long) {
                                var long = new $util.Long(0, 0, true);
                                object.coordinatorLeaseGeneration = options.longs === $String ? long.toString() : options.longs === $Number ? long.toNumber() : typeof $BigInt !== "undefined" && options.longs === $BigInt ? long.toBigInt() : long;
                            } else
                                object.coordinatorLeaseGeneration = options.longs === $String ? "0" : typeof $BigInt !== "undefined" && options.longs === $BigInt ? $BigInt("0") : 0;
                            if (options.bytes === $String)
                                object.coordinatorNodeRid = "";
                            else {
                                object.coordinatorNodeRid = [];
                                if (options.bytes !== $Array)
                                    object.coordinatorNodeRid = $util.newBuffer(object.coordinatorNodeRid);
                            }
                            if ($util.Long) {
                                var long = new $util.Long(0, 0, true);
                                object.coordinatorNodeGeneration = options.longs === $String ? long.toString() : options.longs === $Number ? long.toNumber() : typeof $BigInt !== "undefined" && options.longs === $BigInt ? long.toBigInt() : long;
                            } else
                                object.coordinatorNodeGeneration = options.longs === $String ? "0" : typeof $BigInt !== "undefined" && options.longs === $BigInt ? $BigInt("0") : 0;
                            object.expectedAuthorityStoreVersion = "";
                        }
                        if (message.coordinatorOwnerId != null && $Object.hasOwnProperty.call(message, "coordinatorOwnerId"))
                            object.coordinatorOwnerId = message.coordinatorOwnerId;
                        if (message.coordinatorLeaseGeneration != null && $Object.hasOwnProperty.call(message, "coordinatorLeaseGeneration"))
                            if (typeof $BigInt !== "undefined" && options.longs === $BigInt)
                                object.coordinatorLeaseGeneration = typeof message.coordinatorLeaseGeneration === "number" ? $BigInt(message.coordinatorLeaseGeneration) : $util.Long.fromBits(message.coordinatorLeaseGeneration.low >>> 0, message.coordinatorLeaseGeneration.high >>> 0, true).toBigInt();
                            else if (typeof message.coordinatorLeaseGeneration === "number")
                                object.coordinatorLeaseGeneration = options.longs === $String ? $String(message.coordinatorLeaseGeneration) : message.coordinatorLeaseGeneration;
                            else
                                object.coordinatorLeaseGeneration = options.longs === $String ? $util.Long.prototype.toString.call(message.coordinatorLeaseGeneration) : options.longs === $Number ? new $util.LongBits(message.coordinatorLeaseGeneration.low >>> 0, message.coordinatorLeaseGeneration.high >>> 0).toNumber(true) : message.coordinatorLeaseGeneration;
                        if (message.coordinatorNodeRid != null && $Object.hasOwnProperty.call(message, "coordinatorNodeRid"))
                            object.coordinatorNodeRid = options.bytes === $String ? $util.base64.encode(message.coordinatorNodeRid, 0, message.coordinatorNodeRid.length) : options.bytes === $Array ? $Array.prototype.slice.call(message.coordinatorNodeRid) : message.coordinatorNodeRid;
                        if (message.coordinatorNodeGeneration != null && $Object.hasOwnProperty.call(message, "coordinatorNodeGeneration"))
                            if (typeof $BigInt !== "undefined" && options.longs === $BigInt)
                                object.coordinatorNodeGeneration = typeof message.coordinatorNodeGeneration === "number" ? $BigInt(message.coordinatorNodeGeneration) : $util.Long.fromBits(message.coordinatorNodeGeneration.low >>> 0, message.coordinatorNodeGeneration.high >>> 0, true).toBigInt();
                            else if (typeof message.coordinatorNodeGeneration === "number")
                                object.coordinatorNodeGeneration = options.longs === $String ? $String(message.coordinatorNodeGeneration) : message.coordinatorNodeGeneration;
                            else
                                object.coordinatorNodeGeneration = options.longs === $String ? $util.Long.prototype.toString.call(message.coordinatorNodeGeneration) : options.longs === $Number ? new $util.LongBits(message.coordinatorNodeGeneration.low >>> 0, message.coordinatorNodeGeneration.high >>> 0).toNumber(true) : message.coordinatorNodeGeneration;
                        if (message.expectedAuthorityStoreVersion != null && $Object.hasOwnProperty.call(message, "expectedAuthorityStoreVersion"))
                            object.expectedAuthorityStoreVersion = message.expectedAuthorityStoreVersion;
                        return object;
                    };

                    /**
                     * Converts this RelocationCoordinatorFence to JSON.
                     * @function toJSON
                     * @memberof zlink.experiment.service.v1.RelocationCoordinatorFence
                     * @instance
                     * @returns {Object.<string,*>} JSON object
                     */
                    RelocationCoordinatorFence.prototype.toJSON = function() {
                        return RelocationCoordinatorFence.toObject(this, $protobuf.util.toJSONOptions);
                    };

                    /**
                     * Gets the type url for RelocationCoordinatorFence
                     * @function getTypeUrl
                     * @memberof zlink.experiment.service.v1.RelocationCoordinatorFence
                     * @static
                     * @param {string} [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns {string} The type url
                     */
                    RelocationCoordinatorFence.getTypeUrl = function(prefix) {
                        if (prefix === $undefined)
                            prefix = "type.googleapis.com";
                        return prefix + "/zlink.experiment.service.v1.RelocationCoordinatorFence";
                    };

                    return RelocationCoordinatorFence;
                })();

                v1.RelocationTargetFence = (function() {

                    /**
                     * Properties of a RelocationTargetFence.
                     * @typedef {Object} zlink.experiment.service.v1.RelocationTargetFence.$Properties
                     * @property {Uint8Array|null} [targetNodeRid] RelocationTargetFence targetNodeRid
                     * @property {number|Long|null} [targetNodeGeneration] RelocationTargetFence targetNodeGeneration
                     * @property {string|null} [targetOwnerId] RelocationTargetFence targetOwnerId
                     * @property {number|Long|null} [targetOwnerLeaseGeneration] RelocationTargetFence targetOwnerLeaseGeneration
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */

                    /**
                     * Properties of a RelocationTargetFence.
                     * @memberof zlink.experiment.service.v1
                     * @interface IRelocationTargetFence
                     * @augments zlink.experiment.service.v1.RelocationTargetFence.$Properties
                     * @deprecated Use zlink.experiment.service.v1.RelocationTargetFence.$Properties instead.
                     */

                    /**
                     * Shape of a RelocationTargetFence.
                     * @typedef {zlink.experiment.service.v1.RelocationTargetFence.$Properties} zlink.experiment.service.v1.RelocationTargetFence.$Shape
                     */

                    /**
                     * Constructs a new RelocationTargetFence.
                     * @memberof zlink.experiment.service.v1
                     * @classdesc Represents a RelocationTargetFence.
                     * @constructor
                     * @param {zlink.experiment.service.v1.RelocationTargetFence.$Properties=} [properties] Properties to set
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */
                    var RelocationTargetFence = function (properties) {
                        if (properties)
                            for (var keys = $Object.keys(properties), i = 0; i < keys.length; ++i)
                                if (properties[keys[i]] != null && keys[i] !== "__proto__")
                                    this[keys[i]] = properties[keys[i]];
                    };

                    /**
                     * RelocationTargetFence targetNodeRid.
                     * @member {Uint8Array} targetNodeRid
                     * @memberof zlink.experiment.service.v1.RelocationTargetFence
                     * @instance
                     */
                    RelocationTargetFence.prototype.targetNodeRid = $util.newBuffer([]);

                    /**
                     * RelocationTargetFence targetNodeGeneration.
                     * @member {number|Long} targetNodeGeneration
                     * @memberof zlink.experiment.service.v1.RelocationTargetFence
                     * @instance
                     */
                    RelocationTargetFence.prototype.targetNodeGeneration = $util.Long ? $util.Long.fromBits(0,0,true) : 0;

                    /**
                     * RelocationTargetFence targetOwnerId.
                     * @member {string} targetOwnerId
                     * @memberof zlink.experiment.service.v1.RelocationTargetFence
                     * @instance
                     */
                    RelocationTargetFence.prototype.targetOwnerId = "";

                    /**
                     * RelocationTargetFence targetOwnerLeaseGeneration.
                     * @member {number|Long} targetOwnerLeaseGeneration
                     * @memberof zlink.experiment.service.v1.RelocationTargetFence
                     * @instance
                     */
                    RelocationTargetFence.prototype.targetOwnerLeaseGeneration = $util.Long ? $util.Long.fromBits(0,0,true) : 0;

                    /**
                     * Creates a new RelocationTargetFence instance using the specified properties.
                     * @function create
                     * @memberof zlink.experiment.service.v1.RelocationTargetFence
                     * @static
                     * @param {zlink.experiment.service.v1.RelocationTargetFence.$Properties=} [properties] Properties to set
                     * @returns {zlink.experiment.service.v1.RelocationTargetFence} RelocationTargetFence instance
                     * @type {{
                     *   (properties: zlink.experiment.service.v1.RelocationTargetFence.$Shape): zlink.experiment.service.v1.RelocationTargetFence & zlink.experiment.service.v1.RelocationTargetFence.$Shape;
                     *   (properties?: zlink.experiment.service.v1.RelocationTargetFence.$Properties): zlink.experiment.service.v1.RelocationTargetFence;
                     * }}
                     */
                    RelocationTargetFence.create = function(properties) {
                        return new RelocationTargetFence(properties);
                    };

                    /**
                     * Encodes the specified RelocationTargetFence message. Does not implicitly {@link zlink.experiment.service.v1.RelocationTargetFence.verify|verify} messages.
                     * @function encode
                     * @memberof zlink.experiment.service.v1.RelocationTargetFence
                     * @static
                     * @param {zlink.experiment.service.v1.RelocationTargetFence.$Properties} message RelocationTargetFence message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    RelocationTargetFence.encode = function (message, writer, _depth) {
                        if (!writer)
                            writer = $Writer.create();
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        if (message.targetNodeRid != null && $Object.hasOwnProperty.call(message, "targetNodeRid") && message.targetNodeRid.length)
                            writer.uint32(/* id 1, wireType 2 =*/10).bytes(message.targetNodeRid);
                        if (message.targetNodeGeneration != null && $Object.hasOwnProperty.call(message, "targetNodeGeneration") && (typeof message.targetNodeGeneration === "object" ? message.targetNodeGeneration.low || message.targetNodeGeneration.high : message.targetNodeGeneration !== 0))
                            writer.uint32(/* id 2, wireType 1 =*/17).fixed64(message.targetNodeGeneration);
                        if (message.targetOwnerId != null && $Object.hasOwnProperty.call(message, "targetOwnerId") && message.targetOwnerId !== "")
                            writer.uint32(/* id 3, wireType 2 =*/26).string(message.targetOwnerId);
                        if (message.targetOwnerLeaseGeneration != null && $Object.hasOwnProperty.call(message, "targetOwnerLeaseGeneration") && (typeof message.targetOwnerLeaseGeneration === "object" ? message.targetOwnerLeaseGeneration.low || message.targetOwnerLeaseGeneration.high : message.targetOwnerLeaseGeneration !== 0))
                            writer.uint32(/* id 4, wireType 0 =*/32).uint64(message.targetOwnerLeaseGeneration);
                        if (message.$unknowns != null && $Object.hasOwnProperty.call(message, "$unknowns"))
                            for (var i = 0; i < message.$unknowns.length; ++i)
                                writer.raw(message.$unknowns[i]);
                        return writer;
                    };

                    /**
                     * Encodes the specified RelocationTargetFence message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.RelocationTargetFence.verify|verify} messages.
                     * @function encodeDelimited
                     * @memberof zlink.experiment.service.v1.RelocationTargetFence
                     * @static
                     * @param {zlink.experiment.service.v1.RelocationTargetFence.$Properties} message RelocationTargetFence message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    RelocationTargetFence.encodeDelimited = function(message, writer) {
                        return this.encode(message, (writer || $Writer.create()).fork()).ldelim();
                    };

                    /**
                     * Decodes a RelocationTargetFence message from the specified reader or buffer.
                     * @function decode
                     * @memberof zlink.experiment.service.v1.RelocationTargetFence
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @param {number} [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.RelocationTargetFence & zlink.experiment.service.v1.RelocationTargetFence.$Shape} RelocationTargetFence
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    RelocationTargetFence.decode = function (reader, length, _end, _depth, _target) {
                        if (!(reader instanceof $Reader))
                            reader = $Reader.create(reader);
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $Reader.recursionLimit)
                            throw $Error("max depth exceeded");
                        var end, message, value;
                        if (length === $undefined)
                            end = reader.len;
                        else {
                            end = reader.pos + length;
                            if (end > reader.len)
                                throw $RangeError("index out of range");
                            length = reader.len;
                            reader.len = end;
                        }
                        message = _target || new $root.zlink.experiment.service.v1.RelocationTargetFence();
                        while (reader.pos < end) {
                            var start = reader.pos;
                            var tag = reader.tag();
                            if (tag === _end) {
                                _end = $undefined;
                                break;
                            }
                            var wireType = tag & 7;
                            switch (tag >>>= 3) {
                            case 1: {
                                    if (wireType !== 2)
                                        break;
                                    if ((value = reader.bytes()).length)
                                        message.targetNodeRid = value;
                                    else
                                        delete message.targetNodeRid;
                                    continue;
                                }
                            case 2: {
                                    if (wireType !== 1)
                                        break;
                                    if (typeof (value = reader.fixed64()) === "object" ? value.low || value.high : value !== 0)
                                        message.targetNodeGeneration = value;
                                    else
                                        delete message.targetNodeGeneration;
                                    continue;
                                }
                            case 3: {
                                    if (wireType !== 2)
                                        break;
                                    if ((value = reader.stringVerify()).length)
                                        message.targetOwnerId = value;
                                    else
                                        delete message.targetOwnerId;
                                    continue;
                                }
                            case 4: {
                                    if (wireType !== 0)
                                        break;
                                    if (typeof (value = reader.uint64()) === "object" ? value.low || value.high : value !== 0)
                                        message.targetOwnerLeaseGeneration = value;
                                    else
                                        delete message.targetOwnerLeaseGeneration;
                                    continue;
                                }
                            }
                            reader.skipType(wireType, _depth, tag);
                            if (!reader.discardUnknown) {
                                $util.makeProp(message, "$unknowns", false);
                                (message.$unknowns || (message.$unknowns = [])).push(reader.raw(start, reader.pos));
                            }
                        }
                        if (length !== $undefined) {
                            if (reader.pos !== end)
                                throw $RangeError("index out of range");
                            reader.len = length;
                        }
                        if (_end !== $undefined)
                            throw $Error("missing end group");
                        return message;
                    };

                    /**
                     * Decodes a RelocationTargetFence message from the specified reader or buffer, length delimited.
                     * @function decodeDelimited
                     * @memberof zlink.experiment.service.v1.RelocationTargetFence
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.RelocationTargetFence & zlink.experiment.service.v1.RelocationTargetFence.$Shape} RelocationTargetFence
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    RelocationTargetFence.decodeDelimited = function(reader) {
                        if (!(reader instanceof $Reader))
                            reader = new $Reader(reader);
                        return this.decode(reader, reader.size());
                    };

                    /**
                     * Verifies a RelocationTargetFence message.
                     * @function verify
                     * @memberof zlink.experiment.service.v1.RelocationTargetFence
                     * @static
                     * @param {Object.<string,*>} message Plain object to verify
                     * @returns {string|null} `null` if valid, otherwise the reason why it is not
                     */
                    RelocationTargetFence.verify = function (message, _depth) {
                        if (typeof message !== "object" || message === null)
                            return "object expected";
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            return "max depth exceeded";
                        if (message.targetNodeRid != null && $Object.hasOwnProperty.call(message, "targetNodeRid"))
                            if (!(message.targetNodeRid && typeof message.targetNodeRid.length === "number" || $util.isString(message.targetNodeRid)))
                                return "targetNodeRid: buffer expected";
                        if (message.targetNodeGeneration != null && $Object.hasOwnProperty.call(message, "targetNodeGeneration"))
                            if (!$util.isInteger(message.targetNodeGeneration) && !(message.targetNodeGeneration && $util.isInteger(message.targetNodeGeneration.low) && $util.isInteger(message.targetNodeGeneration.high)))
                                return "targetNodeGeneration: integer|Long expected";
                        if (message.targetOwnerId != null && $Object.hasOwnProperty.call(message, "targetOwnerId"))
                            if (!$util.isString(message.targetOwnerId))
                                return "targetOwnerId: string expected";
                        if (message.targetOwnerLeaseGeneration != null && $Object.hasOwnProperty.call(message, "targetOwnerLeaseGeneration"))
                            if (!$util.isInteger(message.targetOwnerLeaseGeneration) && !(message.targetOwnerLeaseGeneration && $util.isInteger(message.targetOwnerLeaseGeneration.low) && $util.isInteger(message.targetOwnerLeaseGeneration.high)))
                                return "targetOwnerLeaseGeneration: integer|Long expected";
                        return null;
                    };

                    /**
                     * Creates a RelocationTargetFence message from a plain object. Also converts values to their respective internal types.
                     * @function fromObject
                     * @memberof zlink.experiment.service.v1.RelocationTargetFence
                     * @static
                     * @param {Object.<string,*>} object Plain object
                     * @returns {zlink.experiment.service.v1.RelocationTargetFence} RelocationTargetFence
                     */
                    RelocationTargetFence.fromObject = function (object, _depth) {
                        if (object instanceof $root.zlink.experiment.service.v1.RelocationTargetFence)
                            return object;
                        if (!$util.isObject(object))
                            throw $TypeError(".zlink.experiment.service.v1.RelocationTargetFence: object expected");
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var message = new $root.zlink.experiment.service.v1.RelocationTargetFence();
                        if (object.targetNodeRid != null)
                            if (object.targetNodeRid.length)
                                if (typeof object.targetNodeRid === "string")
                                    $util.base64.decode(object.targetNodeRid, message.targetNodeRid = $util.newBuffer($util.base64.length(object.targetNodeRid)), 0);
                                else if (object.targetNodeRid.length >= 0)
                                    message.targetNodeRid = object.targetNodeRid;
                        if (object.targetNodeGeneration != null)
                            if (typeof object.targetNodeGeneration === "object" ? object.targetNodeGeneration.low || object.targetNodeGeneration.high : $Number(object.targetNodeGeneration) !== 0)
                                if ($util.Long)
                                    message.targetNodeGeneration = $util.Long.fromValue(object.targetNodeGeneration, true);
                                else if (typeof object.targetNodeGeneration === "string")
                                    message.targetNodeGeneration = $parseInt(object.targetNodeGeneration, 10);
                                else if (typeof object.targetNodeGeneration === "number")
                                    message.targetNodeGeneration = object.targetNodeGeneration;
                                else if (typeof object.targetNodeGeneration === "object")
                                    message.targetNodeGeneration = new $util.LongBits(object.targetNodeGeneration.low >>> 0, object.targetNodeGeneration.high >>> 0).toNumber(true);
                        if (object.targetOwnerId != null)
                            if (typeof object.targetOwnerId !== "string" || object.targetOwnerId.length)
                                message.targetOwnerId = $String(object.targetOwnerId);
                        if (object.targetOwnerLeaseGeneration != null)
                            if (typeof object.targetOwnerLeaseGeneration === "object" ? object.targetOwnerLeaseGeneration.low || object.targetOwnerLeaseGeneration.high : $Number(object.targetOwnerLeaseGeneration) !== 0)
                                if ($util.Long)
                                    message.targetOwnerLeaseGeneration = $util.Long.fromValue(object.targetOwnerLeaseGeneration, true);
                                else if (typeof object.targetOwnerLeaseGeneration === "string")
                                    message.targetOwnerLeaseGeneration = $parseInt(object.targetOwnerLeaseGeneration, 10);
                                else if (typeof object.targetOwnerLeaseGeneration === "number")
                                    message.targetOwnerLeaseGeneration = object.targetOwnerLeaseGeneration;
                                else if (typeof object.targetOwnerLeaseGeneration === "object")
                                    message.targetOwnerLeaseGeneration = new $util.LongBits(object.targetOwnerLeaseGeneration.low >>> 0, object.targetOwnerLeaseGeneration.high >>> 0).toNumber(true);
                        return message;
                    };

                    /**
                     * Creates a plain object from a RelocationTargetFence message. Also converts values to other types if specified.
                     * @function toObject
                     * @memberof zlink.experiment.service.v1.RelocationTargetFence
                     * @static
                     * @param {zlink.experiment.service.v1.RelocationTargetFence} message RelocationTargetFence
                     * @param {$protobuf.IConversionOptions} [options] Conversion options
                     * @returns {Object.<string,*>} Plain object
                     */
                    RelocationTargetFence.toObject = function (message, options, _depth) {
                        if (!options)
                            options = {};
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var object = {};
                        if (options.defaults) {
                            if (options.bytes === $String)
                                object.targetNodeRid = "";
                            else {
                                object.targetNodeRid = [];
                                if (options.bytes !== $Array)
                                    object.targetNodeRid = $util.newBuffer(object.targetNodeRid);
                            }
                            if ($util.Long) {
                                var long = new $util.Long(0, 0, true);
                                object.targetNodeGeneration = options.longs === $String ? long.toString() : options.longs === $Number ? long.toNumber() : typeof $BigInt !== "undefined" && options.longs === $BigInt ? long.toBigInt() : long;
                            } else
                                object.targetNodeGeneration = options.longs === $String ? "0" : typeof $BigInt !== "undefined" && options.longs === $BigInt ? $BigInt("0") : 0;
                            object.targetOwnerId = "";
                            if ($util.Long) {
                                var long = new $util.Long(0, 0, true);
                                object.targetOwnerLeaseGeneration = options.longs === $String ? long.toString() : options.longs === $Number ? long.toNumber() : typeof $BigInt !== "undefined" && options.longs === $BigInt ? long.toBigInt() : long;
                            } else
                                object.targetOwnerLeaseGeneration = options.longs === $String ? "0" : typeof $BigInt !== "undefined" && options.longs === $BigInt ? $BigInt("0") : 0;
                        }
                        if (message.targetNodeRid != null && $Object.hasOwnProperty.call(message, "targetNodeRid"))
                            object.targetNodeRid = options.bytes === $String ? $util.base64.encode(message.targetNodeRid, 0, message.targetNodeRid.length) : options.bytes === $Array ? $Array.prototype.slice.call(message.targetNodeRid) : message.targetNodeRid;
                        if (message.targetNodeGeneration != null && $Object.hasOwnProperty.call(message, "targetNodeGeneration"))
                            if (typeof $BigInt !== "undefined" && options.longs === $BigInt)
                                object.targetNodeGeneration = typeof message.targetNodeGeneration === "number" ? $BigInt(message.targetNodeGeneration) : $util.Long.fromBits(message.targetNodeGeneration.low >>> 0, message.targetNodeGeneration.high >>> 0, true).toBigInt();
                            else if (typeof message.targetNodeGeneration === "number")
                                object.targetNodeGeneration = options.longs === $String ? $String(message.targetNodeGeneration) : message.targetNodeGeneration;
                            else
                                object.targetNodeGeneration = options.longs === $String ? $util.Long.prototype.toString.call(message.targetNodeGeneration) : options.longs === $Number ? new $util.LongBits(message.targetNodeGeneration.low >>> 0, message.targetNodeGeneration.high >>> 0).toNumber(true) : message.targetNodeGeneration;
                        if (message.targetOwnerId != null && $Object.hasOwnProperty.call(message, "targetOwnerId"))
                            object.targetOwnerId = message.targetOwnerId;
                        if (message.targetOwnerLeaseGeneration != null && $Object.hasOwnProperty.call(message, "targetOwnerLeaseGeneration"))
                            if (typeof $BigInt !== "undefined" && options.longs === $BigInt)
                                object.targetOwnerLeaseGeneration = typeof message.targetOwnerLeaseGeneration === "number" ? $BigInt(message.targetOwnerLeaseGeneration) : $util.Long.fromBits(message.targetOwnerLeaseGeneration.low >>> 0, message.targetOwnerLeaseGeneration.high >>> 0, true).toBigInt();
                            else if (typeof message.targetOwnerLeaseGeneration === "number")
                                object.targetOwnerLeaseGeneration = options.longs === $String ? $String(message.targetOwnerLeaseGeneration) : message.targetOwnerLeaseGeneration;
                            else
                                object.targetOwnerLeaseGeneration = options.longs === $String ? $util.Long.prototype.toString.call(message.targetOwnerLeaseGeneration) : options.longs === $Number ? new $util.LongBits(message.targetOwnerLeaseGeneration.low >>> 0, message.targetOwnerLeaseGeneration.high >>> 0).toNumber(true) : message.targetOwnerLeaseGeneration;
                        return object;
                    };

                    /**
                     * Converts this RelocationTargetFence to JSON.
                     * @function toJSON
                     * @memberof zlink.experiment.service.v1.RelocationTargetFence
                     * @instance
                     * @returns {Object.<string,*>} JSON object
                     */
                    RelocationTargetFence.prototype.toJSON = function() {
                        return RelocationTargetFence.toObject(this, $protobuf.util.toJSONOptions);
                    };

                    /**
                     * Gets the type url for RelocationTargetFence
                     * @function getTypeUrl
                     * @memberof zlink.experiment.service.v1.RelocationTargetFence
                     * @static
                     * @param {string} [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns {string} The type url
                     */
                    RelocationTargetFence.getTypeUrl = function(prefix) {
                        if (prefix === $undefined)
                            prefix = "type.googleapis.com";
                        return prefix + "/zlink.experiment.service.v1.RelocationTargetFence";
                    };

                    return RelocationTargetFence;
                })();

                /**
                 * RelocationRole enum.
                 * @name zlink.experiment.service.v1.RelocationRole
                 * @enum {number}
                 * @property {number} RELOCATION_ROLE_UNSPECIFIED=0 RELOCATION_ROLE_UNSPECIFIED value
                 * @property {number} RELOCATION_ROLE_SOURCE=2 RELOCATION_ROLE_SOURCE value
                 * @property {number} RELOCATION_ROLE_TARGET=3 RELOCATION_ROLE_TARGET value
                 * @property {number} RELOCATION_ROLE_COORDINATOR=4 RELOCATION_ROLE_COORDINATOR value
                 */
                v1.RelocationRole = (function() {
                    var valuesById = $Object.create(null), values = $Object.create(valuesById);
                    values[valuesById[0] = "RELOCATION_ROLE_UNSPECIFIED"] = 0;
                    values[valuesById[2] = "RELOCATION_ROLE_SOURCE"] = 2;
                    values[valuesById[3] = "RELOCATION_ROLE_TARGET"] = 3;
                    values[valuesById[4] = "RELOCATION_ROLE_COORDINATOR"] = 4;
                    return values;
                })();

                v1.RelocationObjectIdentity = (function() {

                    /**
                     * Properties of a RelocationObjectIdentity.
                     * @typedef {Object} zlink.experiment.service.v1.RelocationObjectIdentity.$Properties
                     * @property {zlink.experiment.service.v1.RelocationObjectIdentity.Case1.$Properties|null} [case_1] RelocationObjectIdentity case_1
                     * @property {zlink.experiment.service.v1.RelocationObjectIdentity.Case2.$Properties|null} [case_2] RelocationObjectIdentity case_2
                     * @property {zlink.experiment.service.v1.RelocationObjectIdentity.Case3.$Properties|null} [case_3] RelocationObjectIdentity case_3
                     * @property {"case_1"|"case_2"|"case_3"} [selectedCase] RelocationObjectIdentity selectedCase
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */

                    /**
                     * Properties of a RelocationObjectIdentity.
                     * @memberof zlink.experiment.service.v1
                     * @interface IRelocationObjectIdentity
                     * @augments zlink.experiment.service.v1.RelocationObjectIdentity.$Properties
                     * @deprecated Use zlink.experiment.service.v1.RelocationObjectIdentity.$Properties instead.
                     */

                    /**
                     * Narrowed shape of a RelocationObjectIdentity.
                     * @typedef {{
                     *   case_1?: zlink.experiment.service.v1.RelocationObjectIdentity.Case1.$Shape|null;
                     *   case_2?: zlink.experiment.service.v1.RelocationObjectIdentity.Case2.$Shape|null;
                     *   case_3?: zlink.experiment.service.v1.RelocationObjectIdentity.Case3.$Shape|null;
                     *   $unknowns?: Array.<Uint8Array>;
                     * } & (
                     *   ({ selectedCase?: undefined; case_1?: null; case_2?: null; case_3?: null }|{ selectedCase?: "case_1"; case_1: zlink.experiment.service.v1.RelocationObjectIdentity.Case1.$Shape; case_2?: null; case_3?: null }|{ selectedCase?: "case_2"; case_1?: null; case_2: zlink.experiment.service.v1.RelocationObjectIdentity.Case2.$Shape; case_3?: null }|{ selectedCase?: "case_3"; case_1?: null; case_2?: null; case_3: zlink.experiment.service.v1.RelocationObjectIdentity.Case3.$Shape })
                     * )} zlink.experiment.service.v1.RelocationObjectIdentity.$Shape
                     */

                    /**
                     * Constructs a new RelocationObjectIdentity.
                     * @memberof zlink.experiment.service.v1
                     * @classdesc Represents a RelocationObjectIdentity.
                     * @constructor
                     * @param {zlink.experiment.service.v1.RelocationObjectIdentity.$Properties=} [properties] Properties to set
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */
                    var RelocationObjectIdentity = function (properties) {
                        if (properties)
                            for (var keys = $Object.keys(properties), i = 0; i < keys.length; ++i)
                                if (properties[keys[i]] != null && keys[i] !== "__proto__")
                                    this[keys[i]] = properties[keys[i]];
                    };

                    /**
                     * RelocationObjectIdentity case_1.
                     * @member {zlink.experiment.service.v1.RelocationObjectIdentity.Case1.$Properties|null|undefined} case_1
                     * @memberof zlink.experiment.service.v1.RelocationObjectIdentity
                     * @instance
                     */
                    RelocationObjectIdentity.prototype.case_1 = null;

                    /**
                     * RelocationObjectIdentity case_2.
                     * @member {zlink.experiment.service.v1.RelocationObjectIdentity.Case2.$Properties|null|undefined} case_2
                     * @memberof zlink.experiment.service.v1.RelocationObjectIdentity
                     * @instance
                     */
                    RelocationObjectIdentity.prototype.case_2 = null;

                    /**
                     * RelocationObjectIdentity case_3.
                     * @member {zlink.experiment.service.v1.RelocationObjectIdentity.Case3.$Properties|null|undefined} case_3
                     * @memberof zlink.experiment.service.v1.RelocationObjectIdentity
                     * @instance
                     */
                    RelocationObjectIdentity.prototype.case_3 = null;

                    // OneOf field names bound to virtual getters and setters
                    var $oneOfFields;

                    /**
                     * RelocationObjectIdentity selectedCase.
                     * @member {"case_1"|"case_2"|"case_3"|undefined} selectedCase
                     * @memberof zlink.experiment.service.v1.RelocationObjectIdentity
                     * @instance
                     */
                    $Object.defineProperty(RelocationObjectIdentity.prototype, "selectedCase", {
                        get: $util.oneOfGetter($oneOfFields = ["case_1", "case_2", "case_3"]),
                        set: $util.oneOfSetter($oneOfFields)
                    });

                    /**
                     * Creates a new RelocationObjectIdentity instance using the specified properties.
                     * @function create
                     * @memberof zlink.experiment.service.v1.RelocationObjectIdentity
                     * @static
                     * @param {zlink.experiment.service.v1.RelocationObjectIdentity.$Properties=} [properties] Properties to set
                     * @returns {zlink.experiment.service.v1.RelocationObjectIdentity} RelocationObjectIdentity instance
                     * @type {{
                     *   (properties: zlink.experiment.service.v1.RelocationObjectIdentity.$Shape): zlink.experiment.service.v1.RelocationObjectIdentity & zlink.experiment.service.v1.RelocationObjectIdentity.$Shape;
                     *   (properties?: zlink.experiment.service.v1.RelocationObjectIdentity.$Properties): zlink.experiment.service.v1.RelocationObjectIdentity;
                     * }}
                     */
                    RelocationObjectIdentity.create = function(properties) {
                        return new RelocationObjectIdentity(properties);
                    };

                    /**
                     * Encodes the specified RelocationObjectIdentity message. Does not implicitly {@link zlink.experiment.service.v1.RelocationObjectIdentity.verify|verify} messages.
                     * @function encode
                     * @memberof zlink.experiment.service.v1.RelocationObjectIdentity
                     * @static
                     * @param {zlink.experiment.service.v1.RelocationObjectIdentity.$Properties} message RelocationObjectIdentity message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    RelocationObjectIdentity.encode = function (message, writer, _depth) {
                        if (!writer)
                            writer = $Writer.create();
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        if (message.case_1 != null && $Object.hasOwnProperty.call(message, "case_1"))
                            $root.zlink.experiment.service.v1.RelocationObjectIdentity.Case1.encode(message.case_1, writer.uint32(/* id 1, wireType 2 =*/10).fork(), _depth + 1).ldelim();
                        if (message.case_2 != null && $Object.hasOwnProperty.call(message, "case_2"))
                            $root.zlink.experiment.service.v1.RelocationObjectIdentity.Case2.encode(message.case_2, writer.uint32(/* id 2, wireType 2 =*/18).fork(), _depth + 1).ldelim();
                        if (message.case_3 != null && $Object.hasOwnProperty.call(message, "case_3"))
                            $root.zlink.experiment.service.v1.RelocationObjectIdentity.Case3.encode(message.case_3, writer.uint32(/* id 3, wireType 2 =*/26).fork(), _depth + 1).ldelim();
                        if (message.$unknowns != null && $Object.hasOwnProperty.call(message, "$unknowns"))
                            for (var i = 0; i < message.$unknowns.length; ++i)
                                writer.raw(message.$unknowns[i]);
                        return writer;
                    };

                    /**
                     * Encodes the specified RelocationObjectIdentity message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.RelocationObjectIdentity.verify|verify} messages.
                     * @function encodeDelimited
                     * @memberof zlink.experiment.service.v1.RelocationObjectIdentity
                     * @static
                     * @param {zlink.experiment.service.v1.RelocationObjectIdentity.$Properties} message RelocationObjectIdentity message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    RelocationObjectIdentity.encodeDelimited = function(message, writer) {
                        return this.encode(message, (writer || $Writer.create()).fork()).ldelim();
                    };

                    /**
                     * Decodes a RelocationObjectIdentity message from the specified reader or buffer.
                     * @function decode
                     * @memberof zlink.experiment.service.v1.RelocationObjectIdentity
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @param {number} [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.RelocationObjectIdentity & zlink.experiment.service.v1.RelocationObjectIdentity.$Shape} RelocationObjectIdentity
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    RelocationObjectIdentity.decode = function (reader, length, _end, _depth, _target) {
                        if (!(reader instanceof $Reader))
                            reader = $Reader.create(reader);
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $Reader.recursionLimit)
                            throw $Error("max depth exceeded");
                        var end, message;
                        if (length === $undefined)
                            end = reader.len;
                        else {
                            end = reader.pos + length;
                            if (end > reader.len)
                                throw $RangeError("index out of range");
                            length = reader.len;
                            reader.len = end;
                        }
                        message = _target || new $root.zlink.experiment.service.v1.RelocationObjectIdentity();
                        while (reader.pos < end) {
                            var start = reader.pos;
                            var tag = reader.tag();
                            if (tag === _end) {
                                _end = $undefined;
                                break;
                            }
                            var wireType = tag & 7;
                            switch (tag >>>= 3) {
                            case 1: {
                                    if (wireType !== 2)
                                        break;
                                    message.case_1 = $root.zlink.experiment.service.v1.RelocationObjectIdentity.Case1.decode(reader, reader.size(), $undefined, _depth + 1, message.case_1);
                                    message.selectedCase = "case_1";
                                    continue;
                                }
                            case 2: {
                                    if (wireType !== 2)
                                        break;
                                    message.case_2 = $root.zlink.experiment.service.v1.RelocationObjectIdentity.Case2.decode(reader, reader.size(), $undefined, _depth + 1, message.case_2);
                                    message.selectedCase = "case_2";
                                    continue;
                                }
                            case 3: {
                                    if (wireType !== 2)
                                        break;
                                    message.case_3 = $root.zlink.experiment.service.v1.RelocationObjectIdentity.Case3.decode(reader, reader.size(), $undefined, _depth + 1, message.case_3);
                                    message.selectedCase = "case_3";
                                    continue;
                                }
                            }
                            reader.skipType(wireType, _depth, tag);
                            if (!reader.discardUnknown) {
                                $util.makeProp(message, "$unknowns", false);
                                (message.$unknowns || (message.$unknowns = [])).push(reader.raw(start, reader.pos));
                            }
                        }
                        if (length !== $undefined) {
                            if (reader.pos !== end)
                                throw $RangeError("index out of range");
                            reader.len = length;
                        }
                        if (_end !== $undefined)
                            throw $Error("missing end group");
                        return message;
                    };

                    /**
                     * Decodes a RelocationObjectIdentity message from the specified reader or buffer, length delimited.
                     * @function decodeDelimited
                     * @memberof zlink.experiment.service.v1.RelocationObjectIdentity
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.RelocationObjectIdentity & zlink.experiment.service.v1.RelocationObjectIdentity.$Shape} RelocationObjectIdentity
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    RelocationObjectIdentity.decodeDelimited = function(reader) {
                        if (!(reader instanceof $Reader))
                            reader = new $Reader(reader);
                        return this.decode(reader, reader.size());
                    };

                    /**
                     * Verifies a RelocationObjectIdentity message.
                     * @function verify
                     * @memberof zlink.experiment.service.v1.RelocationObjectIdentity
                     * @static
                     * @param {Object.<string,*>} message Plain object to verify
                     * @returns {string|null} `null` if valid, otherwise the reason why it is not
                     */
                    RelocationObjectIdentity.verify = function (message, _depth) {
                        if (typeof message !== "object" || message === null)
                            return "object expected";
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            return "max depth exceeded";
                        var properties = {};
                        if (message.case_1 != null && $Object.hasOwnProperty.call(message, "case_1")) {
                            properties.selectedCase = 1;
                            {
                                var error = $root.zlink.experiment.service.v1.RelocationObjectIdentity.Case1.verify(message.case_1, _depth + 1);
                                if (error)
                                    return "case_1." + error;
                            }
                        }
                        if (message.case_2 != null && $Object.hasOwnProperty.call(message, "case_2")) {
                            if (properties.selectedCase === 1)
                                return "selectedCase: multiple values";
                            properties.selectedCase = 1;
                            {
                                var error = $root.zlink.experiment.service.v1.RelocationObjectIdentity.Case2.verify(message.case_2, _depth + 1);
                                if (error)
                                    return "case_2." + error;
                            }
                        }
                        if (message.case_3 != null && $Object.hasOwnProperty.call(message, "case_3")) {
                            if (properties.selectedCase === 1)
                                return "selectedCase: multiple values";
                            properties.selectedCase = 1;
                            {
                                var error = $root.zlink.experiment.service.v1.RelocationObjectIdentity.Case3.verify(message.case_3, _depth + 1);
                                if (error)
                                    return "case_3." + error;
                            }
                        }
                        return null;
                    };

                    /**
                     * Creates a RelocationObjectIdentity message from a plain object. Also converts values to their respective internal types.
                     * @function fromObject
                     * @memberof zlink.experiment.service.v1.RelocationObjectIdentity
                     * @static
                     * @param {Object.<string,*>} object Plain object
                     * @returns {zlink.experiment.service.v1.RelocationObjectIdentity} RelocationObjectIdentity
                     */
                    RelocationObjectIdentity.fromObject = function (object, _depth) {
                        if (object instanceof $root.zlink.experiment.service.v1.RelocationObjectIdentity)
                            return object;
                        if (!$util.isObject(object))
                            throw $TypeError(".zlink.experiment.service.v1.RelocationObjectIdentity: object expected");
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var message = new $root.zlink.experiment.service.v1.RelocationObjectIdentity();
                        if (object.case_1 != null) {
                            if (!$util.isObject(object.case_1))
                                throw $TypeError(".zlink.experiment.service.v1.RelocationObjectIdentity.case_1: object expected");
                            message.case_1 = $root.zlink.experiment.service.v1.RelocationObjectIdentity.Case1.fromObject(object.case_1, _depth + 1);
                        }
                        if (object.case_2 != null) {
                            if (!$util.isObject(object.case_2))
                                throw $TypeError(".zlink.experiment.service.v1.RelocationObjectIdentity.case_2: object expected");
                            message.case_2 = $root.zlink.experiment.service.v1.RelocationObjectIdentity.Case2.fromObject(object.case_2, _depth + 1);
                        }
                        if (object.case_3 != null) {
                            if (!$util.isObject(object.case_3))
                                throw $TypeError(".zlink.experiment.service.v1.RelocationObjectIdentity.case_3: object expected");
                            message.case_3 = $root.zlink.experiment.service.v1.RelocationObjectIdentity.Case3.fromObject(object.case_3, _depth + 1);
                        }
                        return message;
                    };

                    /**
                     * Creates a plain object from a RelocationObjectIdentity message. Also converts values to other types if specified.
                     * @function toObject
                     * @memberof zlink.experiment.service.v1.RelocationObjectIdentity
                     * @static
                     * @param {zlink.experiment.service.v1.RelocationObjectIdentity} message RelocationObjectIdentity
                     * @param {$protobuf.IConversionOptions} [options] Conversion options
                     * @returns {Object.<string,*>} Plain object
                     */
                    RelocationObjectIdentity.toObject = function (message, options, _depth) {
                        if (!options)
                            options = {};
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var object = {};
                        if (message.case_1 != null && $Object.hasOwnProperty.call(message, "case_1")) {
                            object.case_1 = $root.zlink.experiment.service.v1.RelocationObjectIdentity.Case1.toObject(message.case_1, options, _depth + 1);
                            if (options.oneofs)
                                object.selectedCase = "case_1";
                        }
                        if (message.case_2 != null && $Object.hasOwnProperty.call(message, "case_2")) {
                            object.case_2 = $root.zlink.experiment.service.v1.RelocationObjectIdentity.Case2.toObject(message.case_2, options, _depth + 1);
                            if (options.oneofs)
                                object.selectedCase = "case_2";
                        }
                        if (message.case_3 != null && $Object.hasOwnProperty.call(message, "case_3")) {
                            object.case_3 = $root.zlink.experiment.service.v1.RelocationObjectIdentity.Case3.toObject(message.case_3, options, _depth + 1);
                            if (options.oneofs)
                                object.selectedCase = "case_3";
                        }
                        return object;
                    };

                    /**
                     * Converts this RelocationObjectIdentity to JSON.
                     * @function toJSON
                     * @memberof zlink.experiment.service.v1.RelocationObjectIdentity
                     * @instance
                     * @returns {Object.<string,*>} JSON object
                     */
                    RelocationObjectIdentity.prototype.toJSON = function() {
                        return RelocationObjectIdentity.toObject(this, $protobuf.util.toJSONOptions);
                    };

                    /**
                     * Gets the type url for RelocationObjectIdentity
                     * @function getTypeUrl
                     * @memberof zlink.experiment.service.v1.RelocationObjectIdentity
                     * @static
                     * @param {string} [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns {string} The type url
                     */
                    RelocationObjectIdentity.getTypeUrl = function(prefix) {
                        if (prefix === $undefined)
                            prefix = "type.googleapis.com";
                        return prefix + "/zlink.experiment.service.v1.RelocationObjectIdentity";
                    };

                    RelocationObjectIdentity.Case1 = (function() {

                        /**
                         * Properties of a Case1.
                         * @typedef {Object} zlink.experiment.service.v1.RelocationObjectIdentity.Case1.$Properties
                         * @property {string|null} [actorId] Case1 actorId
                         * @property {number|Long|null} [actorObjectGeneration] Case1 actorObjectGeneration
                         * @property {number|Long|null} [expectedAuthorityOwnerGeneration] Case1 expectedAuthorityOwnerGeneration
                         * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                         */

                        /**
                         * Properties of a Case1.
                         * @memberof zlink.experiment.service.v1.RelocationObjectIdentity
                         * @interface ICase1
                         * @augments zlink.experiment.service.v1.RelocationObjectIdentity.Case1.$Properties
                         * @deprecated Use zlink.experiment.service.v1.RelocationObjectIdentity.Case1.$Properties instead.
                         */

                        /**
                         * Shape of a Case1.
                         * @typedef {zlink.experiment.service.v1.RelocationObjectIdentity.Case1.$Properties} zlink.experiment.service.v1.RelocationObjectIdentity.Case1.$Shape
                         */

                        /**
                         * Constructs a new Case1.
                         * @memberof zlink.experiment.service.v1.RelocationObjectIdentity
                         * @classdesc Represents a Case1.
                         * @constructor
                         * @param {zlink.experiment.service.v1.RelocationObjectIdentity.Case1.$Properties=} [properties] Properties to set
                         * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                         */
                        var Case1 = function (properties) {
                            if (properties)
                                for (var keys = $Object.keys(properties), i = 0; i < keys.length; ++i)
                                    if (properties[keys[i]] != null && keys[i] !== "__proto__")
                                        this[keys[i]] = properties[keys[i]];
                        };

                        /**
                         * Case1 actorId.
                         * @member {string} actorId
                         * @memberof zlink.experiment.service.v1.RelocationObjectIdentity.Case1
                         * @instance
                         */
                        Case1.prototype.actorId = "";

                        /**
                         * Case1 actorObjectGeneration.
                         * @member {number|Long} actorObjectGeneration
                         * @memberof zlink.experiment.service.v1.RelocationObjectIdentity.Case1
                         * @instance
                         */
                        Case1.prototype.actorObjectGeneration = $util.Long ? $util.Long.fromBits(0,0,true) : 0;

                        /**
                         * Case1 expectedAuthorityOwnerGeneration.
                         * @member {number|Long} expectedAuthorityOwnerGeneration
                         * @memberof zlink.experiment.service.v1.RelocationObjectIdentity.Case1
                         * @instance
                         */
                        Case1.prototype.expectedAuthorityOwnerGeneration = $util.Long ? $util.Long.fromBits(0,0,true) : 0;

                        /**
                         * Creates a new Case1 instance using the specified properties.
                         * @function create
                         * @memberof zlink.experiment.service.v1.RelocationObjectIdentity.Case1
                         * @static
                         * @param {zlink.experiment.service.v1.RelocationObjectIdentity.Case1.$Properties=} [properties] Properties to set
                         * @returns {zlink.experiment.service.v1.RelocationObjectIdentity.Case1} Case1 instance
                         * @type {{
                         *   (properties: zlink.experiment.service.v1.RelocationObjectIdentity.Case1.$Shape): zlink.experiment.service.v1.RelocationObjectIdentity.Case1 & zlink.experiment.service.v1.RelocationObjectIdentity.Case1.$Shape;
                         *   (properties?: zlink.experiment.service.v1.RelocationObjectIdentity.Case1.$Properties): zlink.experiment.service.v1.RelocationObjectIdentity.Case1;
                         * }}
                         */
                        Case1.create = function(properties) {
                            return new Case1(properties);
                        };

                        /**
                         * Encodes the specified Case1 message. Does not implicitly {@link zlink.experiment.service.v1.RelocationObjectIdentity.Case1.verify|verify} messages.
                         * @function encode
                         * @memberof zlink.experiment.service.v1.RelocationObjectIdentity.Case1
                         * @static
                         * @param {zlink.experiment.service.v1.RelocationObjectIdentity.Case1.$Properties} message Case1 message or plain object to encode
                         * @param {$protobuf.Writer} [writer] Writer to encode to
                         * @returns {$protobuf.Writer} Writer
                         */
                        Case1.encode = function (message, writer, _depth) {
                            if (!writer)
                                writer = $Writer.create();
                            if (_depth === $undefined)
                                _depth = 0;
                            if (_depth > $util.recursionLimit)
                                throw $Error("max depth exceeded");
                            if (message.expectedAuthorityOwnerGeneration != null && $Object.hasOwnProperty.call(message, "expectedAuthorityOwnerGeneration") && (typeof message.expectedAuthorityOwnerGeneration === "object" ? message.expectedAuthorityOwnerGeneration.low || message.expectedAuthorityOwnerGeneration.high : message.expectedAuthorityOwnerGeneration !== 0))
                                writer.uint32(/* id 2, wireType 0 =*/16).uint64(message.expectedAuthorityOwnerGeneration);
                            if (message.actorId != null && $Object.hasOwnProperty.call(message, "actorId") && message.actorId !== "")
                                writer.uint32(/* id 3, wireType 2 =*/26).string(message.actorId);
                            if (message.actorObjectGeneration != null && $Object.hasOwnProperty.call(message, "actorObjectGeneration") && (typeof message.actorObjectGeneration === "object" ? message.actorObjectGeneration.low || message.actorObjectGeneration.high : message.actorObjectGeneration !== 0))
                                writer.uint32(/* id 4, wireType 0 =*/32).uint64(message.actorObjectGeneration);
                            if (message.$unknowns != null && $Object.hasOwnProperty.call(message, "$unknowns"))
                                for (var i = 0; i < message.$unknowns.length; ++i)
                                    writer.raw(message.$unknowns[i]);
                            return writer;
                        };

                        /**
                         * Encodes the specified Case1 message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.RelocationObjectIdentity.Case1.verify|verify} messages.
                         * @function encodeDelimited
                         * @memberof zlink.experiment.service.v1.RelocationObjectIdentity.Case1
                         * @static
                         * @param {zlink.experiment.service.v1.RelocationObjectIdentity.Case1.$Properties} message Case1 message or plain object to encode
                         * @param {$protobuf.Writer} [writer] Writer to encode to
                         * @returns {$protobuf.Writer} Writer
                         */
                        Case1.encodeDelimited = function(message, writer) {
                            return this.encode(message, (writer || $Writer.create()).fork()).ldelim();
                        };

                        /**
                         * Decodes a Case1 message from the specified reader or buffer.
                         * @function decode
                         * @memberof zlink.experiment.service.v1.RelocationObjectIdentity.Case1
                         * @static
                         * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                         * @param {number} [length] Message length if known beforehand
                         * @returns {zlink.experiment.service.v1.RelocationObjectIdentity.Case1 & zlink.experiment.service.v1.RelocationObjectIdentity.Case1.$Shape} Case1
                         * @throws {Error} If the payload is not a reader or valid buffer
                         * @throws {$protobuf.util.ProtocolError} If required fields are missing
                         */
                        Case1.decode = function (reader, length, _end, _depth, _target) {
                            if (!(reader instanceof $Reader))
                                reader = $Reader.create(reader);
                            if (_depth === $undefined)
                                _depth = 0;
                            if (_depth > $Reader.recursionLimit)
                                throw $Error("max depth exceeded");
                            var end, message, value;
                            if (length === $undefined)
                                end = reader.len;
                            else {
                                end = reader.pos + length;
                                if (end > reader.len)
                                    throw $RangeError("index out of range");
                                length = reader.len;
                                reader.len = end;
                            }
                            message = _target || new $root.zlink.experiment.service.v1.RelocationObjectIdentity.Case1();
                            while (reader.pos < end) {
                                var start = reader.pos;
                                var tag = reader.tag();
                                if (tag === _end) {
                                    _end = $undefined;
                                    break;
                                }
                                var wireType = tag & 7;
                                switch (tag >>>= 3) {
                                case 3: {
                                        if (wireType !== 2)
                                            break;
                                        if ((value = reader.stringVerify()).length)
                                            message.actorId = value;
                                        else
                                            delete message.actorId;
                                        continue;
                                    }
                                case 4: {
                                        if (wireType !== 0)
                                            break;
                                        if (typeof (value = reader.uint64()) === "object" ? value.low || value.high : value !== 0)
                                            message.actorObjectGeneration = value;
                                        else
                                            delete message.actorObjectGeneration;
                                        continue;
                                    }
                                case 2: {
                                        if (wireType !== 0)
                                            break;
                                        if (typeof (value = reader.uint64()) === "object" ? value.low || value.high : value !== 0)
                                            message.expectedAuthorityOwnerGeneration = value;
                                        else
                                            delete message.expectedAuthorityOwnerGeneration;
                                        continue;
                                    }
                                }
                                reader.skipType(wireType, _depth, tag);
                                if (!reader.discardUnknown) {
                                    $util.makeProp(message, "$unknowns", false);
                                    (message.$unknowns || (message.$unknowns = [])).push(reader.raw(start, reader.pos));
                                }
                            }
                            if (length !== $undefined) {
                                if (reader.pos !== end)
                                    throw $RangeError("index out of range");
                                reader.len = length;
                            }
                            if (_end !== $undefined)
                                throw $Error("missing end group");
                            return message;
                        };

                        /**
                         * Decodes a Case1 message from the specified reader or buffer, length delimited.
                         * @function decodeDelimited
                         * @memberof zlink.experiment.service.v1.RelocationObjectIdentity.Case1
                         * @static
                         * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                         * @returns {zlink.experiment.service.v1.RelocationObjectIdentity.Case1 & zlink.experiment.service.v1.RelocationObjectIdentity.Case1.$Shape} Case1
                         * @throws {Error} If the payload is not a reader or valid buffer
                         * @throws {$protobuf.util.ProtocolError} If required fields are missing
                         */
                        Case1.decodeDelimited = function(reader) {
                            if (!(reader instanceof $Reader))
                                reader = new $Reader(reader);
                            return this.decode(reader, reader.size());
                        };

                        /**
                         * Verifies a Case1 message.
                         * @function verify
                         * @memberof zlink.experiment.service.v1.RelocationObjectIdentity.Case1
                         * @static
                         * @param {Object.<string,*>} message Plain object to verify
                         * @returns {string|null} `null` if valid, otherwise the reason why it is not
                         */
                        Case1.verify = function (message, _depth) {
                            if (typeof message !== "object" || message === null)
                                return "object expected";
                            if (_depth === $undefined)
                                _depth = 0;
                            if (_depth > $util.recursionLimit)
                                return "max depth exceeded";
                            if (message.actorId != null && $Object.hasOwnProperty.call(message, "actorId"))
                                if (!$util.isString(message.actorId))
                                    return "actorId: string expected";
                            if (message.actorObjectGeneration != null && $Object.hasOwnProperty.call(message, "actorObjectGeneration"))
                                if (!$util.isInteger(message.actorObjectGeneration) && !(message.actorObjectGeneration && $util.isInteger(message.actorObjectGeneration.low) && $util.isInteger(message.actorObjectGeneration.high)))
                                    return "actorObjectGeneration: integer|Long expected";
                            if (message.expectedAuthorityOwnerGeneration != null && $Object.hasOwnProperty.call(message, "expectedAuthorityOwnerGeneration"))
                                if (!$util.isInteger(message.expectedAuthorityOwnerGeneration) && !(message.expectedAuthorityOwnerGeneration && $util.isInteger(message.expectedAuthorityOwnerGeneration.low) && $util.isInteger(message.expectedAuthorityOwnerGeneration.high)))
                                    return "expectedAuthorityOwnerGeneration: integer|Long expected";
                            return null;
                        };

                        /**
                         * Creates a Case1 message from a plain object. Also converts values to their respective internal types.
                         * @function fromObject
                         * @memberof zlink.experiment.service.v1.RelocationObjectIdentity.Case1
                         * @static
                         * @param {Object.<string,*>} object Plain object
                         * @returns {zlink.experiment.service.v1.RelocationObjectIdentity.Case1} Case1
                         */
                        Case1.fromObject = function (object, _depth) {
                            if (object instanceof $root.zlink.experiment.service.v1.RelocationObjectIdentity.Case1)
                                return object;
                            if (!$util.isObject(object))
                                throw $TypeError(".zlink.experiment.service.v1.RelocationObjectIdentity.Case1: object expected");
                            if (_depth === $undefined)
                                _depth = 0;
                            if (_depth > $util.recursionLimit)
                                throw $Error("max depth exceeded");
                            var message = new $root.zlink.experiment.service.v1.RelocationObjectIdentity.Case1();
                            if (object.actorId != null)
                                if (typeof object.actorId !== "string" || object.actorId.length)
                                    message.actorId = $String(object.actorId);
                            if (object.actorObjectGeneration != null)
                                if (typeof object.actorObjectGeneration === "object" ? object.actorObjectGeneration.low || object.actorObjectGeneration.high : $Number(object.actorObjectGeneration) !== 0)
                                    if ($util.Long)
                                        message.actorObjectGeneration = $util.Long.fromValue(object.actorObjectGeneration, true);
                                    else if (typeof object.actorObjectGeneration === "string")
                                        message.actorObjectGeneration = $parseInt(object.actorObjectGeneration, 10);
                                    else if (typeof object.actorObjectGeneration === "number")
                                        message.actorObjectGeneration = object.actorObjectGeneration;
                                    else if (typeof object.actorObjectGeneration === "object")
                                        message.actorObjectGeneration = new $util.LongBits(object.actorObjectGeneration.low >>> 0, object.actorObjectGeneration.high >>> 0).toNumber(true);
                            if (object.expectedAuthorityOwnerGeneration != null)
                                if (typeof object.expectedAuthorityOwnerGeneration === "object" ? object.expectedAuthorityOwnerGeneration.low || object.expectedAuthorityOwnerGeneration.high : $Number(object.expectedAuthorityOwnerGeneration) !== 0)
                                    if ($util.Long)
                                        message.expectedAuthorityOwnerGeneration = $util.Long.fromValue(object.expectedAuthorityOwnerGeneration, true);
                                    else if (typeof object.expectedAuthorityOwnerGeneration === "string")
                                        message.expectedAuthorityOwnerGeneration = $parseInt(object.expectedAuthorityOwnerGeneration, 10);
                                    else if (typeof object.expectedAuthorityOwnerGeneration === "number")
                                        message.expectedAuthorityOwnerGeneration = object.expectedAuthorityOwnerGeneration;
                                    else if (typeof object.expectedAuthorityOwnerGeneration === "object")
                                        message.expectedAuthorityOwnerGeneration = new $util.LongBits(object.expectedAuthorityOwnerGeneration.low >>> 0, object.expectedAuthorityOwnerGeneration.high >>> 0).toNumber(true);
                            return message;
                        };

                        /**
                         * Creates a plain object from a Case1 message. Also converts values to other types if specified.
                         * @function toObject
                         * @memberof zlink.experiment.service.v1.RelocationObjectIdentity.Case1
                         * @static
                         * @param {zlink.experiment.service.v1.RelocationObjectIdentity.Case1} message Case1
                         * @param {$protobuf.IConversionOptions} [options] Conversion options
                         * @returns {Object.<string,*>} Plain object
                         */
                        Case1.toObject = function (message, options, _depth) {
                            if (!options)
                                options = {};
                            if (_depth === $undefined)
                                _depth = 0;
                            if (_depth > $util.recursionLimit)
                                throw $Error("max depth exceeded");
                            var object = {};
                            if (options.defaults) {
                                if ($util.Long) {
                                    var long = new $util.Long(0, 0, true);
                                    object.expectedAuthorityOwnerGeneration = options.longs === $String ? long.toString() : options.longs === $Number ? long.toNumber() : typeof $BigInt !== "undefined" && options.longs === $BigInt ? long.toBigInt() : long;
                                } else
                                    object.expectedAuthorityOwnerGeneration = options.longs === $String ? "0" : typeof $BigInt !== "undefined" && options.longs === $BigInt ? $BigInt("0") : 0;
                                object.actorId = "";
                                if ($util.Long) {
                                    var long = new $util.Long(0, 0, true);
                                    object.actorObjectGeneration = options.longs === $String ? long.toString() : options.longs === $Number ? long.toNumber() : typeof $BigInt !== "undefined" && options.longs === $BigInt ? long.toBigInt() : long;
                                } else
                                    object.actorObjectGeneration = options.longs === $String ? "0" : typeof $BigInt !== "undefined" && options.longs === $BigInt ? $BigInt("0") : 0;
                            }
                            if (message.expectedAuthorityOwnerGeneration != null && $Object.hasOwnProperty.call(message, "expectedAuthorityOwnerGeneration"))
                                if (typeof $BigInt !== "undefined" && options.longs === $BigInt)
                                    object.expectedAuthorityOwnerGeneration = typeof message.expectedAuthorityOwnerGeneration === "number" ? $BigInt(message.expectedAuthorityOwnerGeneration) : $util.Long.fromBits(message.expectedAuthorityOwnerGeneration.low >>> 0, message.expectedAuthorityOwnerGeneration.high >>> 0, true).toBigInt();
                                else if (typeof message.expectedAuthorityOwnerGeneration === "number")
                                    object.expectedAuthorityOwnerGeneration = options.longs === $String ? $String(message.expectedAuthorityOwnerGeneration) : message.expectedAuthorityOwnerGeneration;
                                else
                                    object.expectedAuthorityOwnerGeneration = options.longs === $String ? $util.Long.prototype.toString.call(message.expectedAuthorityOwnerGeneration) : options.longs === $Number ? new $util.LongBits(message.expectedAuthorityOwnerGeneration.low >>> 0, message.expectedAuthorityOwnerGeneration.high >>> 0).toNumber(true) : message.expectedAuthorityOwnerGeneration;
                            if (message.actorId != null && $Object.hasOwnProperty.call(message, "actorId"))
                                object.actorId = message.actorId;
                            if (message.actorObjectGeneration != null && $Object.hasOwnProperty.call(message, "actorObjectGeneration"))
                                if (typeof $BigInt !== "undefined" && options.longs === $BigInt)
                                    object.actorObjectGeneration = typeof message.actorObjectGeneration === "number" ? $BigInt(message.actorObjectGeneration) : $util.Long.fromBits(message.actorObjectGeneration.low >>> 0, message.actorObjectGeneration.high >>> 0, true).toBigInt();
                                else if (typeof message.actorObjectGeneration === "number")
                                    object.actorObjectGeneration = options.longs === $String ? $String(message.actorObjectGeneration) : message.actorObjectGeneration;
                                else
                                    object.actorObjectGeneration = options.longs === $String ? $util.Long.prototype.toString.call(message.actorObjectGeneration) : options.longs === $Number ? new $util.LongBits(message.actorObjectGeneration.low >>> 0, message.actorObjectGeneration.high >>> 0).toNumber(true) : message.actorObjectGeneration;
                            return object;
                        };

                        /**
                         * Converts this Case1 to JSON.
                         * @function toJSON
                         * @memberof zlink.experiment.service.v1.RelocationObjectIdentity.Case1
                         * @instance
                         * @returns {Object.<string,*>} JSON object
                         */
                        Case1.prototype.toJSON = function() {
                            return Case1.toObject(this, $protobuf.util.toJSONOptions);
                        };

                        /**
                         * Gets the type url for Case1
                         * @function getTypeUrl
                         * @memberof zlink.experiment.service.v1.RelocationObjectIdentity.Case1
                         * @static
                         * @param {string} [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                         * @returns {string} The type url
                         */
                        Case1.getTypeUrl = function(prefix) {
                            if (prefix === $undefined)
                                prefix = "type.googleapis.com";
                            return prefix + "/zlink.experiment.service.v1.RelocationObjectIdentity.Case1";
                        };

                        return Case1;
                    })();

                    RelocationObjectIdentity.Case2 = (function() {

                        /**
                         * Properties of a Case2.
                         * @typedef {Object} zlink.experiment.service.v1.RelocationObjectIdentity.Case2.$Properties
                         * @property {zlink.experiment.service.v1.SpotRef.$Properties|null} [spot] Case2 spot
                         * @property {number|Long|null} [expectedAuthorityOwnerGeneration] Case2 expectedAuthorityOwnerGeneration
                         * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                         */

                        /**
                         * Properties of a Case2.
                         * @memberof zlink.experiment.service.v1.RelocationObjectIdentity
                         * @interface ICase2
                         * @augments zlink.experiment.service.v1.RelocationObjectIdentity.Case2.$Properties
                         * @deprecated Use zlink.experiment.service.v1.RelocationObjectIdentity.Case2.$Properties instead.
                         */

                        /**
                         * Shape of a Case2.
                         * @typedef {zlink.experiment.service.v1.RelocationObjectIdentity.Case2.$Properties} zlink.experiment.service.v1.RelocationObjectIdentity.Case2.$Shape
                         */

                        /**
                         * Constructs a new Case2.
                         * @memberof zlink.experiment.service.v1.RelocationObjectIdentity
                         * @classdesc Represents a Case2.
                         * @constructor
                         * @param {zlink.experiment.service.v1.RelocationObjectIdentity.Case2.$Properties=} [properties] Properties to set
                         * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                         */
                        var Case2 = function (properties) {
                            if (properties)
                                for (var keys = $Object.keys(properties), i = 0; i < keys.length; ++i)
                                    if (properties[keys[i]] != null && keys[i] !== "__proto__")
                                        this[keys[i]] = properties[keys[i]];
                        };

                        /**
                         * Case2 spot.
                         * @member {zlink.experiment.service.v1.SpotRef.$Properties|null|undefined} spot
                         * @memberof zlink.experiment.service.v1.RelocationObjectIdentity.Case2
                         * @instance
                         */
                        Case2.prototype.spot = null;

                        /**
                         * Case2 expectedAuthorityOwnerGeneration.
                         * @member {number|Long} expectedAuthorityOwnerGeneration
                         * @memberof zlink.experiment.service.v1.RelocationObjectIdentity.Case2
                         * @instance
                         */
                        Case2.prototype.expectedAuthorityOwnerGeneration = $util.Long ? $util.Long.fromBits(0,0,true) : 0;

                        /**
                         * Creates a new Case2 instance using the specified properties.
                         * @function create
                         * @memberof zlink.experiment.service.v1.RelocationObjectIdentity.Case2
                         * @static
                         * @param {zlink.experiment.service.v1.RelocationObjectIdentity.Case2.$Properties=} [properties] Properties to set
                         * @returns {zlink.experiment.service.v1.RelocationObjectIdentity.Case2} Case2 instance
                         * @type {{
                         *   (properties: zlink.experiment.service.v1.RelocationObjectIdentity.Case2.$Shape): zlink.experiment.service.v1.RelocationObjectIdentity.Case2 & zlink.experiment.service.v1.RelocationObjectIdentity.Case2.$Shape;
                         *   (properties?: zlink.experiment.service.v1.RelocationObjectIdentity.Case2.$Properties): zlink.experiment.service.v1.RelocationObjectIdentity.Case2;
                         * }}
                         */
                        Case2.create = function(properties) {
                            return new Case2(properties);
                        };

                        /**
                         * Encodes the specified Case2 message. Does not implicitly {@link zlink.experiment.service.v1.RelocationObjectIdentity.Case2.verify|verify} messages.
                         * @function encode
                         * @memberof zlink.experiment.service.v1.RelocationObjectIdentity.Case2
                         * @static
                         * @param {zlink.experiment.service.v1.RelocationObjectIdentity.Case2.$Properties} message Case2 message or plain object to encode
                         * @param {$protobuf.Writer} [writer] Writer to encode to
                         * @returns {$protobuf.Writer} Writer
                         */
                        Case2.encode = function (message, writer, _depth) {
                            if (!writer)
                                writer = $Writer.create();
                            if (_depth === $undefined)
                                _depth = 0;
                            if (_depth > $util.recursionLimit)
                                throw $Error("max depth exceeded");
                            if (message.spot != null && $Object.hasOwnProperty.call(message, "spot"))
                                $root.zlink.experiment.service.v1.SpotRef.encode(message.spot, writer.uint32(/* id 1, wireType 2 =*/10).fork(), _depth + 1).ldelim();
                            if (message.expectedAuthorityOwnerGeneration != null && $Object.hasOwnProperty.call(message, "expectedAuthorityOwnerGeneration") && (typeof message.expectedAuthorityOwnerGeneration === "object" ? message.expectedAuthorityOwnerGeneration.low || message.expectedAuthorityOwnerGeneration.high : message.expectedAuthorityOwnerGeneration !== 0))
                                writer.uint32(/* id 2, wireType 0 =*/16).uint64(message.expectedAuthorityOwnerGeneration);
                            if (message.$unknowns != null && $Object.hasOwnProperty.call(message, "$unknowns"))
                                for (var i = 0; i < message.$unknowns.length; ++i)
                                    writer.raw(message.$unknowns[i]);
                            return writer;
                        };

                        /**
                         * Encodes the specified Case2 message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.RelocationObjectIdentity.Case2.verify|verify} messages.
                         * @function encodeDelimited
                         * @memberof zlink.experiment.service.v1.RelocationObjectIdentity.Case2
                         * @static
                         * @param {zlink.experiment.service.v1.RelocationObjectIdentity.Case2.$Properties} message Case2 message or plain object to encode
                         * @param {$protobuf.Writer} [writer] Writer to encode to
                         * @returns {$protobuf.Writer} Writer
                         */
                        Case2.encodeDelimited = function(message, writer) {
                            return this.encode(message, (writer || $Writer.create()).fork()).ldelim();
                        };

                        /**
                         * Decodes a Case2 message from the specified reader or buffer.
                         * @function decode
                         * @memberof zlink.experiment.service.v1.RelocationObjectIdentity.Case2
                         * @static
                         * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                         * @param {number} [length] Message length if known beforehand
                         * @returns {zlink.experiment.service.v1.RelocationObjectIdentity.Case2 & zlink.experiment.service.v1.RelocationObjectIdentity.Case2.$Shape} Case2
                         * @throws {Error} If the payload is not a reader or valid buffer
                         * @throws {$protobuf.util.ProtocolError} If required fields are missing
                         */
                        Case2.decode = function (reader, length, _end, _depth, _target) {
                            if (!(reader instanceof $Reader))
                                reader = $Reader.create(reader);
                            if (_depth === $undefined)
                                _depth = 0;
                            if (_depth > $Reader.recursionLimit)
                                throw $Error("max depth exceeded");
                            var end, message, value;
                            if (length === $undefined)
                                end = reader.len;
                            else {
                                end = reader.pos + length;
                                if (end > reader.len)
                                    throw $RangeError("index out of range");
                                length = reader.len;
                                reader.len = end;
                            }
                            message = _target || new $root.zlink.experiment.service.v1.RelocationObjectIdentity.Case2();
                            while (reader.pos < end) {
                                var start = reader.pos;
                                var tag = reader.tag();
                                if (tag === _end) {
                                    _end = $undefined;
                                    break;
                                }
                                var wireType = tag & 7;
                                switch (tag >>>= 3) {
                                case 1: {
                                        if (wireType !== 2)
                                            break;
                                        message.spot = $root.zlink.experiment.service.v1.SpotRef.decode(reader, reader.size(), $undefined, _depth + 1, message.spot);
                                        continue;
                                    }
                                case 2: {
                                        if (wireType !== 0)
                                            break;
                                        if (typeof (value = reader.uint64()) === "object" ? value.low || value.high : value !== 0)
                                            message.expectedAuthorityOwnerGeneration = value;
                                        else
                                            delete message.expectedAuthorityOwnerGeneration;
                                        continue;
                                    }
                                }
                                reader.skipType(wireType, _depth, tag);
                                if (!reader.discardUnknown) {
                                    $util.makeProp(message, "$unknowns", false);
                                    (message.$unknowns || (message.$unknowns = [])).push(reader.raw(start, reader.pos));
                                }
                            }
                            if (length !== $undefined) {
                                if (reader.pos !== end)
                                    throw $RangeError("index out of range");
                                reader.len = length;
                            }
                            if (_end !== $undefined)
                                throw $Error("missing end group");
                            return message;
                        };

                        /**
                         * Decodes a Case2 message from the specified reader or buffer, length delimited.
                         * @function decodeDelimited
                         * @memberof zlink.experiment.service.v1.RelocationObjectIdentity.Case2
                         * @static
                         * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                         * @returns {zlink.experiment.service.v1.RelocationObjectIdentity.Case2 & zlink.experiment.service.v1.RelocationObjectIdentity.Case2.$Shape} Case2
                         * @throws {Error} If the payload is not a reader or valid buffer
                         * @throws {$protobuf.util.ProtocolError} If required fields are missing
                         */
                        Case2.decodeDelimited = function(reader) {
                            if (!(reader instanceof $Reader))
                                reader = new $Reader(reader);
                            return this.decode(reader, reader.size());
                        };

                        /**
                         * Verifies a Case2 message.
                         * @function verify
                         * @memberof zlink.experiment.service.v1.RelocationObjectIdentity.Case2
                         * @static
                         * @param {Object.<string,*>} message Plain object to verify
                         * @returns {string|null} `null` if valid, otherwise the reason why it is not
                         */
                        Case2.verify = function (message, _depth) {
                            if (typeof message !== "object" || message === null)
                                return "object expected";
                            if (_depth === $undefined)
                                _depth = 0;
                            if (_depth > $util.recursionLimit)
                                return "max depth exceeded";
                            if (message.spot != null && $Object.hasOwnProperty.call(message, "spot")) {
                                var error = $root.zlink.experiment.service.v1.SpotRef.verify(message.spot, _depth + 1);
                                if (error)
                                    return "spot." + error;
                            }
                            if (message.expectedAuthorityOwnerGeneration != null && $Object.hasOwnProperty.call(message, "expectedAuthorityOwnerGeneration"))
                                if (!$util.isInteger(message.expectedAuthorityOwnerGeneration) && !(message.expectedAuthorityOwnerGeneration && $util.isInteger(message.expectedAuthorityOwnerGeneration.low) && $util.isInteger(message.expectedAuthorityOwnerGeneration.high)))
                                    return "expectedAuthorityOwnerGeneration: integer|Long expected";
                            return null;
                        };

                        /**
                         * Creates a Case2 message from a plain object. Also converts values to their respective internal types.
                         * @function fromObject
                         * @memberof zlink.experiment.service.v1.RelocationObjectIdentity.Case2
                         * @static
                         * @param {Object.<string,*>} object Plain object
                         * @returns {zlink.experiment.service.v1.RelocationObjectIdentity.Case2} Case2
                         */
                        Case2.fromObject = function (object, _depth) {
                            if (object instanceof $root.zlink.experiment.service.v1.RelocationObjectIdentity.Case2)
                                return object;
                            if (!$util.isObject(object))
                                throw $TypeError(".zlink.experiment.service.v1.RelocationObjectIdentity.Case2: object expected");
                            if (_depth === $undefined)
                                _depth = 0;
                            if (_depth > $util.recursionLimit)
                                throw $Error("max depth exceeded");
                            var message = new $root.zlink.experiment.service.v1.RelocationObjectIdentity.Case2();
                            if (object.spot != null) {
                                if (!$util.isObject(object.spot))
                                    throw $TypeError(".zlink.experiment.service.v1.RelocationObjectIdentity.Case2.spot: object expected");
                                message.spot = $root.zlink.experiment.service.v1.SpotRef.fromObject(object.spot, _depth + 1);
                            }
                            if (object.expectedAuthorityOwnerGeneration != null)
                                if (typeof object.expectedAuthorityOwnerGeneration === "object" ? object.expectedAuthorityOwnerGeneration.low || object.expectedAuthorityOwnerGeneration.high : $Number(object.expectedAuthorityOwnerGeneration) !== 0)
                                    if ($util.Long)
                                        message.expectedAuthorityOwnerGeneration = $util.Long.fromValue(object.expectedAuthorityOwnerGeneration, true);
                                    else if (typeof object.expectedAuthorityOwnerGeneration === "string")
                                        message.expectedAuthorityOwnerGeneration = $parseInt(object.expectedAuthorityOwnerGeneration, 10);
                                    else if (typeof object.expectedAuthorityOwnerGeneration === "number")
                                        message.expectedAuthorityOwnerGeneration = object.expectedAuthorityOwnerGeneration;
                                    else if (typeof object.expectedAuthorityOwnerGeneration === "object")
                                        message.expectedAuthorityOwnerGeneration = new $util.LongBits(object.expectedAuthorityOwnerGeneration.low >>> 0, object.expectedAuthorityOwnerGeneration.high >>> 0).toNumber(true);
                            return message;
                        };

                        /**
                         * Creates a plain object from a Case2 message. Also converts values to other types if specified.
                         * @function toObject
                         * @memberof zlink.experiment.service.v1.RelocationObjectIdentity.Case2
                         * @static
                         * @param {zlink.experiment.service.v1.RelocationObjectIdentity.Case2} message Case2
                         * @param {$protobuf.IConversionOptions} [options] Conversion options
                         * @returns {Object.<string,*>} Plain object
                         */
                        Case2.toObject = function (message, options, _depth) {
                            if (!options)
                                options = {};
                            if (_depth === $undefined)
                                _depth = 0;
                            if (_depth > $util.recursionLimit)
                                throw $Error("max depth exceeded");
                            var object = {};
                            if (options.defaults) {
                                object.spot = null;
                                if ($util.Long) {
                                    var long = new $util.Long(0, 0, true);
                                    object.expectedAuthorityOwnerGeneration = options.longs === $String ? long.toString() : options.longs === $Number ? long.toNumber() : typeof $BigInt !== "undefined" && options.longs === $BigInt ? long.toBigInt() : long;
                                } else
                                    object.expectedAuthorityOwnerGeneration = options.longs === $String ? "0" : typeof $BigInt !== "undefined" && options.longs === $BigInt ? $BigInt("0") : 0;
                            }
                            if (message.spot != null && $Object.hasOwnProperty.call(message, "spot"))
                                object.spot = $root.zlink.experiment.service.v1.SpotRef.toObject(message.spot, options, _depth + 1);
                            if (message.expectedAuthorityOwnerGeneration != null && $Object.hasOwnProperty.call(message, "expectedAuthorityOwnerGeneration"))
                                if (typeof $BigInt !== "undefined" && options.longs === $BigInt)
                                    object.expectedAuthorityOwnerGeneration = typeof message.expectedAuthorityOwnerGeneration === "number" ? $BigInt(message.expectedAuthorityOwnerGeneration) : $util.Long.fromBits(message.expectedAuthorityOwnerGeneration.low >>> 0, message.expectedAuthorityOwnerGeneration.high >>> 0, true).toBigInt();
                                else if (typeof message.expectedAuthorityOwnerGeneration === "number")
                                    object.expectedAuthorityOwnerGeneration = options.longs === $String ? $String(message.expectedAuthorityOwnerGeneration) : message.expectedAuthorityOwnerGeneration;
                                else
                                    object.expectedAuthorityOwnerGeneration = options.longs === $String ? $util.Long.prototype.toString.call(message.expectedAuthorityOwnerGeneration) : options.longs === $Number ? new $util.LongBits(message.expectedAuthorityOwnerGeneration.low >>> 0, message.expectedAuthorityOwnerGeneration.high >>> 0).toNumber(true) : message.expectedAuthorityOwnerGeneration;
                            return object;
                        };

                        /**
                         * Converts this Case2 to JSON.
                         * @function toJSON
                         * @memberof zlink.experiment.service.v1.RelocationObjectIdentity.Case2
                         * @instance
                         * @returns {Object.<string,*>} JSON object
                         */
                        Case2.prototype.toJSON = function() {
                            return Case2.toObject(this, $protobuf.util.toJSONOptions);
                        };

                        /**
                         * Gets the type url for Case2
                         * @function getTypeUrl
                         * @memberof zlink.experiment.service.v1.RelocationObjectIdentity.Case2
                         * @static
                         * @param {string} [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                         * @returns {string} The type url
                         */
                        Case2.getTypeUrl = function(prefix) {
                            if (prefix === $undefined)
                                prefix = "type.googleapis.com";
                            return prefix + "/zlink.experiment.service.v1.RelocationObjectIdentity.Case2";
                        };

                        return Case2;
                    })();

                    RelocationObjectIdentity.Case3 = (function() {

                        /**
                         * Properties of a Case3.
                         * @typedef {Object} zlink.experiment.service.v1.RelocationObjectIdentity.Case3.$Properties
                         * @property {string|null} [instanceType] Case3 instanceType
                         * @property {string|null} [spotId] Case3 spotId
                         * @property {number|Long|null} [objectGeneration] Case3 objectGeneration
                         * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                         */

                        /**
                         * Properties of a Case3.
                         * @memberof zlink.experiment.service.v1.RelocationObjectIdentity
                         * @interface ICase3
                         * @augments zlink.experiment.service.v1.RelocationObjectIdentity.Case3.$Properties
                         * @deprecated Use zlink.experiment.service.v1.RelocationObjectIdentity.Case3.$Properties instead.
                         */

                        /**
                         * Shape of a Case3.
                         * @typedef {zlink.experiment.service.v1.RelocationObjectIdentity.Case3.$Properties} zlink.experiment.service.v1.RelocationObjectIdentity.Case3.$Shape
                         */

                        /**
                         * Constructs a new Case3.
                         * @memberof zlink.experiment.service.v1.RelocationObjectIdentity
                         * @classdesc Represents a Case3.
                         * @constructor
                         * @param {zlink.experiment.service.v1.RelocationObjectIdentity.Case3.$Properties=} [properties] Properties to set
                         * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                         */
                        var Case3 = function (properties) {
                            if (properties)
                                for (var keys = $Object.keys(properties), i = 0; i < keys.length; ++i)
                                    if (properties[keys[i]] != null && keys[i] !== "__proto__")
                                        this[keys[i]] = properties[keys[i]];
                        };

                        /**
                         * Case3 instanceType.
                         * @member {string} instanceType
                         * @memberof zlink.experiment.service.v1.RelocationObjectIdentity.Case3
                         * @instance
                         */
                        Case3.prototype.instanceType = "";

                        /**
                         * Case3 spotId.
                         * @member {string} spotId
                         * @memberof zlink.experiment.service.v1.RelocationObjectIdentity.Case3
                         * @instance
                         */
                        Case3.prototype.spotId = "";

                        /**
                         * Case3 objectGeneration.
                         * @member {number|Long} objectGeneration
                         * @memberof zlink.experiment.service.v1.RelocationObjectIdentity.Case3
                         * @instance
                         */
                        Case3.prototype.objectGeneration = $util.Long ? $util.Long.fromBits(0,0,true) : 0;

                        /**
                         * Creates a new Case3 instance using the specified properties.
                         * @function create
                         * @memberof zlink.experiment.service.v1.RelocationObjectIdentity.Case3
                         * @static
                         * @param {zlink.experiment.service.v1.RelocationObjectIdentity.Case3.$Properties=} [properties] Properties to set
                         * @returns {zlink.experiment.service.v1.RelocationObjectIdentity.Case3} Case3 instance
                         * @type {{
                         *   (properties: zlink.experiment.service.v1.RelocationObjectIdentity.Case3.$Shape): zlink.experiment.service.v1.RelocationObjectIdentity.Case3 & zlink.experiment.service.v1.RelocationObjectIdentity.Case3.$Shape;
                         *   (properties?: zlink.experiment.service.v1.RelocationObjectIdentity.Case3.$Properties): zlink.experiment.service.v1.RelocationObjectIdentity.Case3;
                         * }}
                         */
                        Case3.create = function(properties) {
                            return new Case3(properties);
                        };

                        /**
                         * Encodes the specified Case3 message. Does not implicitly {@link zlink.experiment.service.v1.RelocationObjectIdentity.Case3.verify|verify} messages.
                         * @function encode
                         * @memberof zlink.experiment.service.v1.RelocationObjectIdentity.Case3
                         * @static
                         * @param {zlink.experiment.service.v1.RelocationObjectIdentity.Case3.$Properties} message Case3 message or plain object to encode
                         * @param {$protobuf.Writer} [writer] Writer to encode to
                         * @returns {$protobuf.Writer} Writer
                         */
                        Case3.encode = function (message, writer, _depth) {
                            if (!writer)
                                writer = $Writer.create();
                            if (_depth === $undefined)
                                _depth = 0;
                            if (_depth > $util.recursionLimit)
                                throw $Error("max depth exceeded");
                            if (message.instanceType != null && $Object.hasOwnProperty.call(message, "instanceType") && message.instanceType !== "")
                                writer.uint32(/* id 1, wireType 2 =*/10).string(message.instanceType);
                            if (message.spotId != null && $Object.hasOwnProperty.call(message, "spotId") && message.spotId !== "")
                                writer.uint32(/* id 2, wireType 2 =*/18).string(message.spotId);
                            if (message.objectGeneration != null && $Object.hasOwnProperty.call(message, "objectGeneration") && (typeof message.objectGeneration === "object" ? message.objectGeneration.low || message.objectGeneration.high : message.objectGeneration !== 0))
                                writer.uint32(/* id 3, wireType 0 =*/24).uint64(message.objectGeneration);
                            if (message.$unknowns != null && $Object.hasOwnProperty.call(message, "$unknowns"))
                                for (var i = 0; i < message.$unknowns.length; ++i)
                                    writer.raw(message.$unknowns[i]);
                            return writer;
                        };

                        /**
                         * Encodes the specified Case3 message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.RelocationObjectIdentity.Case3.verify|verify} messages.
                         * @function encodeDelimited
                         * @memberof zlink.experiment.service.v1.RelocationObjectIdentity.Case3
                         * @static
                         * @param {zlink.experiment.service.v1.RelocationObjectIdentity.Case3.$Properties} message Case3 message or plain object to encode
                         * @param {$protobuf.Writer} [writer] Writer to encode to
                         * @returns {$protobuf.Writer} Writer
                         */
                        Case3.encodeDelimited = function(message, writer) {
                            return this.encode(message, (writer || $Writer.create()).fork()).ldelim();
                        };

                        /**
                         * Decodes a Case3 message from the specified reader or buffer.
                         * @function decode
                         * @memberof zlink.experiment.service.v1.RelocationObjectIdentity.Case3
                         * @static
                         * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                         * @param {number} [length] Message length if known beforehand
                         * @returns {zlink.experiment.service.v1.RelocationObjectIdentity.Case3 & zlink.experiment.service.v1.RelocationObjectIdentity.Case3.$Shape} Case3
                         * @throws {Error} If the payload is not a reader or valid buffer
                         * @throws {$protobuf.util.ProtocolError} If required fields are missing
                         */
                        Case3.decode = function (reader, length, _end, _depth, _target) {
                            if (!(reader instanceof $Reader))
                                reader = $Reader.create(reader);
                            if (_depth === $undefined)
                                _depth = 0;
                            if (_depth > $Reader.recursionLimit)
                                throw $Error("max depth exceeded");
                            var end, message, value;
                            if (length === $undefined)
                                end = reader.len;
                            else {
                                end = reader.pos + length;
                                if (end > reader.len)
                                    throw $RangeError("index out of range");
                                length = reader.len;
                                reader.len = end;
                            }
                            message = _target || new $root.zlink.experiment.service.v1.RelocationObjectIdentity.Case3();
                            while (reader.pos < end) {
                                var start = reader.pos;
                                var tag = reader.tag();
                                if (tag === _end) {
                                    _end = $undefined;
                                    break;
                                }
                                var wireType = tag & 7;
                                switch (tag >>>= 3) {
                                case 1: {
                                        if (wireType !== 2)
                                            break;
                                        if ((value = reader.stringVerify()).length)
                                            message.instanceType = value;
                                        else
                                            delete message.instanceType;
                                        continue;
                                    }
                                case 2: {
                                        if (wireType !== 2)
                                            break;
                                        if ((value = reader.stringVerify()).length)
                                            message.spotId = value;
                                        else
                                            delete message.spotId;
                                        continue;
                                    }
                                case 3: {
                                        if (wireType !== 0)
                                            break;
                                        if (typeof (value = reader.uint64()) === "object" ? value.low || value.high : value !== 0)
                                            message.objectGeneration = value;
                                        else
                                            delete message.objectGeneration;
                                        continue;
                                    }
                                }
                                reader.skipType(wireType, _depth, tag);
                                if (!reader.discardUnknown) {
                                    $util.makeProp(message, "$unknowns", false);
                                    (message.$unknowns || (message.$unknowns = [])).push(reader.raw(start, reader.pos));
                                }
                            }
                            if (length !== $undefined) {
                                if (reader.pos !== end)
                                    throw $RangeError("index out of range");
                                reader.len = length;
                            }
                            if (_end !== $undefined)
                                throw $Error("missing end group");
                            return message;
                        };

                        /**
                         * Decodes a Case3 message from the specified reader or buffer, length delimited.
                         * @function decodeDelimited
                         * @memberof zlink.experiment.service.v1.RelocationObjectIdentity.Case3
                         * @static
                         * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                         * @returns {zlink.experiment.service.v1.RelocationObjectIdentity.Case3 & zlink.experiment.service.v1.RelocationObjectIdentity.Case3.$Shape} Case3
                         * @throws {Error} If the payload is not a reader or valid buffer
                         * @throws {$protobuf.util.ProtocolError} If required fields are missing
                         */
                        Case3.decodeDelimited = function(reader) {
                            if (!(reader instanceof $Reader))
                                reader = new $Reader(reader);
                            return this.decode(reader, reader.size());
                        };

                        /**
                         * Verifies a Case3 message.
                         * @function verify
                         * @memberof zlink.experiment.service.v1.RelocationObjectIdentity.Case3
                         * @static
                         * @param {Object.<string,*>} message Plain object to verify
                         * @returns {string|null} `null` if valid, otherwise the reason why it is not
                         */
                        Case3.verify = function (message, _depth) {
                            if (typeof message !== "object" || message === null)
                                return "object expected";
                            if (_depth === $undefined)
                                _depth = 0;
                            if (_depth > $util.recursionLimit)
                                return "max depth exceeded";
                            if (message.instanceType != null && $Object.hasOwnProperty.call(message, "instanceType"))
                                if (!$util.isString(message.instanceType))
                                    return "instanceType: string expected";
                            if (message.spotId != null && $Object.hasOwnProperty.call(message, "spotId"))
                                if (!$util.isString(message.spotId))
                                    return "spotId: string expected";
                            if (message.objectGeneration != null && $Object.hasOwnProperty.call(message, "objectGeneration"))
                                if (!$util.isInteger(message.objectGeneration) && !(message.objectGeneration && $util.isInteger(message.objectGeneration.low) && $util.isInteger(message.objectGeneration.high)))
                                    return "objectGeneration: integer|Long expected";
                            return null;
                        };

                        /**
                         * Creates a Case3 message from a plain object. Also converts values to their respective internal types.
                         * @function fromObject
                         * @memberof zlink.experiment.service.v1.RelocationObjectIdentity.Case3
                         * @static
                         * @param {Object.<string,*>} object Plain object
                         * @returns {zlink.experiment.service.v1.RelocationObjectIdentity.Case3} Case3
                         */
                        Case3.fromObject = function (object, _depth) {
                            if (object instanceof $root.zlink.experiment.service.v1.RelocationObjectIdentity.Case3)
                                return object;
                            if (!$util.isObject(object))
                                throw $TypeError(".zlink.experiment.service.v1.RelocationObjectIdentity.Case3: object expected");
                            if (_depth === $undefined)
                                _depth = 0;
                            if (_depth > $util.recursionLimit)
                                throw $Error("max depth exceeded");
                            var message = new $root.zlink.experiment.service.v1.RelocationObjectIdentity.Case3();
                            if (object.instanceType != null)
                                if (typeof object.instanceType !== "string" || object.instanceType.length)
                                    message.instanceType = $String(object.instanceType);
                            if (object.spotId != null)
                                if (typeof object.spotId !== "string" || object.spotId.length)
                                    message.spotId = $String(object.spotId);
                            if (object.objectGeneration != null)
                                if (typeof object.objectGeneration === "object" ? object.objectGeneration.low || object.objectGeneration.high : $Number(object.objectGeneration) !== 0)
                                    if ($util.Long)
                                        message.objectGeneration = $util.Long.fromValue(object.objectGeneration, true);
                                    else if (typeof object.objectGeneration === "string")
                                        message.objectGeneration = $parseInt(object.objectGeneration, 10);
                                    else if (typeof object.objectGeneration === "number")
                                        message.objectGeneration = object.objectGeneration;
                                    else if (typeof object.objectGeneration === "object")
                                        message.objectGeneration = new $util.LongBits(object.objectGeneration.low >>> 0, object.objectGeneration.high >>> 0).toNumber(true);
                            return message;
                        };

                        /**
                         * Creates a plain object from a Case3 message. Also converts values to other types if specified.
                         * @function toObject
                         * @memberof zlink.experiment.service.v1.RelocationObjectIdentity.Case3
                         * @static
                         * @param {zlink.experiment.service.v1.RelocationObjectIdentity.Case3} message Case3
                         * @param {$protobuf.IConversionOptions} [options] Conversion options
                         * @returns {Object.<string,*>} Plain object
                         */
                        Case3.toObject = function (message, options, _depth) {
                            if (!options)
                                options = {};
                            if (_depth === $undefined)
                                _depth = 0;
                            if (_depth > $util.recursionLimit)
                                throw $Error("max depth exceeded");
                            var object = {};
                            if (options.defaults) {
                                object.instanceType = "";
                                object.spotId = "";
                                if ($util.Long) {
                                    var long = new $util.Long(0, 0, true);
                                    object.objectGeneration = options.longs === $String ? long.toString() : options.longs === $Number ? long.toNumber() : typeof $BigInt !== "undefined" && options.longs === $BigInt ? long.toBigInt() : long;
                                } else
                                    object.objectGeneration = options.longs === $String ? "0" : typeof $BigInt !== "undefined" && options.longs === $BigInt ? $BigInt("0") : 0;
                            }
                            if (message.instanceType != null && $Object.hasOwnProperty.call(message, "instanceType"))
                                object.instanceType = message.instanceType;
                            if (message.spotId != null && $Object.hasOwnProperty.call(message, "spotId"))
                                object.spotId = message.spotId;
                            if (message.objectGeneration != null && $Object.hasOwnProperty.call(message, "objectGeneration"))
                                if (typeof $BigInt !== "undefined" && options.longs === $BigInt)
                                    object.objectGeneration = typeof message.objectGeneration === "number" ? $BigInt(message.objectGeneration) : $util.Long.fromBits(message.objectGeneration.low >>> 0, message.objectGeneration.high >>> 0, true).toBigInt();
                                else if (typeof message.objectGeneration === "number")
                                    object.objectGeneration = options.longs === $String ? $String(message.objectGeneration) : message.objectGeneration;
                                else
                                    object.objectGeneration = options.longs === $String ? $util.Long.prototype.toString.call(message.objectGeneration) : options.longs === $Number ? new $util.LongBits(message.objectGeneration.low >>> 0, message.objectGeneration.high >>> 0).toNumber(true) : message.objectGeneration;
                            return object;
                        };

                        /**
                         * Converts this Case3 to JSON.
                         * @function toJSON
                         * @memberof zlink.experiment.service.v1.RelocationObjectIdentity.Case3
                         * @instance
                         * @returns {Object.<string,*>} JSON object
                         */
                        Case3.prototype.toJSON = function() {
                            return Case3.toObject(this, $protobuf.util.toJSONOptions);
                        };

                        /**
                         * Gets the type url for Case3
                         * @function getTypeUrl
                         * @memberof zlink.experiment.service.v1.RelocationObjectIdentity.Case3
                         * @static
                         * @param {string} [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                         * @returns {string} The type url
                         */
                        Case3.getTypeUrl = function(prefix) {
                            if (prefix === $undefined)
                                prefix = "type.googleapis.com";
                            return prefix + "/zlink.experiment.service.v1.RelocationObjectIdentity.Case3";
                        };

                        return Case3;
                    })();

                    return RelocationObjectIdentity;
                })();

                v1.RelocationPrepare = (function() {

                    /**
                     * Properties of a RelocationPrepare.
                     * @typedef {Object} zlink.experiment.service.v1.RelocationPrepare.$Properties
                     * @property {zlink.experiment.service.v1.RelocationId.$Properties|null} [relocation] RelocationPrepare relocation
                     * @property {number|Long|null} [targetAttemptGeneration] RelocationPrepare targetAttemptGeneration
                     * @property {zlink.experiment.service.v1.RelocationCoordinatorFence.$Properties|null} [coordinator] RelocationPrepare coordinator
                     * @property {zlink.experiment.service.v1.RelocationTargetFence.$Properties|null} [target] RelocationPrepare target
                     * @property {zlink.experiment.service.v1.RelocationRole|null} [initiatorRole] RelocationPrepare initiatorRole
                     * @property {zlink.experiment.service.v1.RelocationObjectIdentity.$Properties|null} [object] RelocationPrepare object
                     * @property {Uint8Array|null} [sourceNodeRid] RelocationPrepare sourceNodeRid
                     * @property {number|Long|null} [sourceNodeGeneration] RelocationPrepare sourceNodeGeneration
                     * @property {number|Long|null} [payloadTotalLength] RelocationPrepare payloadTotalLength
                     * @property {number|null} [payloadChunkCount] RelocationPrepare payloadChunkCount
                     * @property {number|null} [payloadChecksumCrc32c] RelocationPrepare payloadChecksumCrc32c
                     * @property {number|Long|null} [applicationVersion] RelocationPrepare applicationVersion
                     * @property {number|Long|null} [deadlineUnixMs] RelocationPrepare deadlineUnixMs
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */

                    /**
                     * Properties of a RelocationPrepare.
                     * @memberof zlink.experiment.service.v1
                     * @interface IRelocationPrepare
                     * @augments zlink.experiment.service.v1.RelocationPrepare.$Properties
                     * @deprecated Use zlink.experiment.service.v1.RelocationPrepare.$Properties instead.
                     */

                    /**
                     * Shape of a RelocationPrepare.
                     * @typedef {{
                     *   relocation?: zlink.experiment.service.v1.RelocationId.$Shape|null;
                     *   targetAttemptGeneration?: number|Long|null;
                     *   coordinator?: zlink.experiment.service.v1.RelocationCoordinatorFence.$Shape|null;
                     *   target?: zlink.experiment.service.v1.RelocationTargetFence.$Shape|null;
                     *   initiatorRole?: zlink.experiment.service.v1.RelocationRole|null;
                     *   object?: zlink.experiment.service.v1.RelocationObjectIdentity.$Shape|null;
                     *   sourceNodeRid?: Uint8Array|null;
                     *   sourceNodeGeneration?: number|Long|null;
                     *   payloadTotalLength?: number|Long|null;
                     *   payloadChunkCount?: number|null;
                     *   payloadChecksumCrc32c?: number|null;
                     *   applicationVersion?: number|Long|null;
                     *   deadlineUnixMs?: number|Long|null;
                     *   $unknowns?: Array.<Uint8Array>;
                     * }} zlink.experiment.service.v1.RelocationPrepare.$Shape
                     */

                    /**
                     * Constructs a new RelocationPrepare.
                     * @memberof zlink.experiment.service.v1
                     * @classdesc Represents a RelocationPrepare.
                     * @constructor
                     * @param {zlink.experiment.service.v1.RelocationPrepare.$Properties=} [properties] Properties to set
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */
                    var RelocationPrepare = function (properties) {
                        if (properties)
                            for (var keys = $Object.keys(properties), i = 0; i < keys.length; ++i)
                                if (properties[keys[i]] != null && keys[i] !== "__proto__")
                                    this[keys[i]] = properties[keys[i]];
                    };

                    /**
                     * RelocationPrepare relocation.
                     * @member {zlink.experiment.service.v1.RelocationId.$Properties|null|undefined} relocation
                     * @memberof zlink.experiment.service.v1.RelocationPrepare
                     * @instance
                     */
                    RelocationPrepare.prototype.relocation = null;

                    /**
                     * RelocationPrepare targetAttemptGeneration.
                     * @member {number|Long} targetAttemptGeneration
                     * @memberof zlink.experiment.service.v1.RelocationPrepare
                     * @instance
                     */
                    RelocationPrepare.prototype.targetAttemptGeneration = $util.Long ? $util.Long.fromBits(0,0,true) : 0;

                    /**
                     * RelocationPrepare coordinator.
                     * @member {zlink.experiment.service.v1.RelocationCoordinatorFence.$Properties|null|undefined} coordinator
                     * @memberof zlink.experiment.service.v1.RelocationPrepare
                     * @instance
                     */
                    RelocationPrepare.prototype.coordinator = null;

                    /**
                     * RelocationPrepare target.
                     * @member {zlink.experiment.service.v1.RelocationTargetFence.$Properties|null|undefined} target
                     * @memberof zlink.experiment.service.v1.RelocationPrepare
                     * @instance
                     */
                    RelocationPrepare.prototype.target = null;

                    /**
                     * RelocationPrepare initiatorRole.
                     * @member {zlink.experiment.service.v1.RelocationRole} initiatorRole
                     * @memberof zlink.experiment.service.v1.RelocationPrepare
                     * @instance
                     */
                    RelocationPrepare.prototype.initiatorRole = 0;

                    /**
                     * RelocationPrepare object.
                     * @member {zlink.experiment.service.v1.RelocationObjectIdentity.$Properties|null|undefined} object
                     * @memberof zlink.experiment.service.v1.RelocationPrepare
                     * @instance
                     */
                    RelocationPrepare.prototype.object = null;

                    /**
                     * RelocationPrepare sourceNodeRid.
                     * @member {Uint8Array} sourceNodeRid
                     * @memberof zlink.experiment.service.v1.RelocationPrepare
                     * @instance
                     */
                    RelocationPrepare.prototype.sourceNodeRid = $util.newBuffer([]);

                    /**
                     * RelocationPrepare sourceNodeGeneration.
                     * @member {number|Long} sourceNodeGeneration
                     * @memberof zlink.experiment.service.v1.RelocationPrepare
                     * @instance
                     */
                    RelocationPrepare.prototype.sourceNodeGeneration = $util.Long ? $util.Long.fromBits(0,0,true) : 0;

                    /**
                     * RelocationPrepare payloadTotalLength.
                     * @member {number|Long|null|undefined} payloadTotalLength
                     * @memberof zlink.experiment.service.v1.RelocationPrepare
                     * @instance
                     */
                    RelocationPrepare.prototype.payloadTotalLength = null;

                    /**
                     * RelocationPrepare payloadChunkCount.
                     * @member {number|null|undefined} payloadChunkCount
                     * @memberof zlink.experiment.service.v1.RelocationPrepare
                     * @instance
                     */
                    RelocationPrepare.prototype.payloadChunkCount = null;

                    /**
                     * RelocationPrepare payloadChecksumCrc32c.
                     * @member {number|null|undefined} payloadChecksumCrc32c
                     * @memberof zlink.experiment.service.v1.RelocationPrepare
                     * @instance
                     */
                    RelocationPrepare.prototype.payloadChecksumCrc32c = null;

                    /**
                     * RelocationPrepare applicationVersion.
                     * @member {number|Long|null|undefined} applicationVersion
                     * @memberof zlink.experiment.service.v1.RelocationPrepare
                     * @instance
                     */
                    RelocationPrepare.prototype.applicationVersion = null;

                    /**
                     * RelocationPrepare deadlineUnixMs.
                     * @member {number|Long} deadlineUnixMs
                     * @memberof zlink.experiment.service.v1.RelocationPrepare
                     * @instance
                     */
                    RelocationPrepare.prototype.deadlineUnixMs = $util.Long ? $util.Long.fromBits(0,0,true) : 0;

                    // OneOf field names bound to virtual getters and setters
                    var $oneOfFields;

                    // Virtual OneOf for proto3 optional field
                    $Object.defineProperty(RelocationPrepare.prototype, "_payloadTotalLength", {
                        get: $util.oneOfGetter($oneOfFields = ["payloadTotalLength"]),
                        set: $util.oneOfSetter($oneOfFields)
                    });

                    // Virtual OneOf for proto3 optional field
                    $Object.defineProperty(RelocationPrepare.prototype, "_payloadChunkCount", {
                        get: $util.oneOfGetter($oneOfFields = ["payloadChunkCount"]),
                        set: $util.oneOfSetter($oneOfFields)
                    });

                    // Virtual OneOf for proto3 optional field
                    $Object.defineProperty(RelocationPrepare.prototype, "_payloadChecksumCrc32c", {
                        get: $util.oneOfGetter($oneOfFields = ["payloadChecksumCrc32c"]),
                        set: $util.oneOfSetter($oneOfFields)
                    });

                    // Virtual OneOf for proto3 optional field
                    $Object.defineProperty(RelocationPrepare.prototype, "_applicationVersion", {
                        get: $util.oneOfGetter($oneOfFields = ["applicationVersion"]),
                        set: $util.oneOfSetter($oneOfFields)
                    });

                    /**
                     * Creates a new RelocationPrepare instance using the specified properties.
                     * @function create
                     * @memberof zlink.experiment.service.v1.RelocationPrepare
                     * @static
                     * @param {zlink.experiment.service.v1.RelocationPrepare.$Properties=} [properties] Properties to set
                     * @returns {zlink.experiment.service.v1.RelocationPrepare} RelocationPrepare instance
                     * @type {{
                     *   (properties: zlink.experiment.service.v1.RelocationPrepare.$Shape): zlink.experiment.service.v1.RelocationPrepare & zlink.experiment.service.v1.RelocationPrepare.$Shape;
                     *   (properties?: zlink.experiment.service.v1.RelocationPrepare.$Properties): zlink.experiment.service.v1.RelocationPrepare;
                     * }}
                     */
                    RelocationPrepare.create = function(properties) {
                        return new RelocationPrepare(properties);
                    };

                    /**
                     * Encodes the specified RelocationPrepare message. Does not implicitly {@link zlink.experiment.service.v1.RelocationPrepare.verify|verify} messages.
                     * @function encode
                     * @memberof zlink.experiment.service.v1.RelocationPrepare
                     * @static
                     * @param {zlink.experiment.service.v1.RelocationPrepare.$Properties} message RelocationPrepare message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    RelocationPrepare.encode = function (message, writer, _depth) {
                        if (!writer)
                            writer = $Writer.create();
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        if (message.relocation != null && $Object.hasOwnProperty.call(message, "relocation"))
                            $root.zlink.experiment.service.v1.RelocationId.encode(message.relocation, writer.uint32(/* id 1, wireType 2 =*/10).fork(), _depth + 1).ldelim();
                        if (message.targetAttemptGeneration != null && $Object.hasOwnProperty.call(message, "targetAttemptGeneration") && (typeof message.targetAttemptGeneration === "object" ? message.targetAttemptGeneration.low || message.targetAttemptGeneration.high : message.targetAttemptGeneration !== 0))
                            writer.uint32(/* id 2, wireType 0 =*/16).uint64(message.targetAttemptGeneration);
                        if (message.coordinator != null && $Object.hasOwnProperty.call(message, "coordinator"))
                            $root.zlink.experiment.service.v1.RelocationCoordinatorFence.encode(message.coordinator, writer.uint32(/* id 3, wireType 2 =*/26).fork(), _depth + 1).ldelim();
                        if (message.target != null && $Object.hasOwnProperty.call(message, "target"))
                            $root.zlink.experiment.service.v1.RelocationTargetFence.encode(message.target, writer.uint32(/* id 4, wireType 2 =*/34).fork(), _depth + 1).ldelim();
                        if (message.initiatorRole != null && $Object.hasOwnProperty.call(message, "initiatorRole") && message.initiatorRole !== 0)
                            writer.uint32(/* id 5, wireType 0 =*/40).int32(message.initiatorRole);
                        if (message.object != null && $Object.hasOwnProperty.call(message, "object"))
                            $root.zlink.experiment.service.v1.RelocationObjectIdentity.encode(message.object, writer.uint32(/* id 6, wireType 2 =*/50).fork(), _depth + 1).ldelim();
                        if (message.sourceNodeRid != null && $Object.hasOwnProperty.call(message, "sourceNodeRid") && message.sourceNodeRid.length)
                            writer.uint32(/* id 7, wireType 2 =*/58).bytes(message.sourceNodeRid);
                        if (message.sourceNodeGeneration != null && $Object.hasOwnProperty.call(message, "sourceNodeGeneration") && (typeof message.sourceNodeGeneration === "object" ? message.sourceNodeGeneration.low || message.sourceNodeGeneration.high : message.sourceNodeGeneration !== 0))
                            writer.uint32(/* id 8, wireType 1 =*/65).fixed64(message.sourceNodeGeneration);
                        if (message.payloadTotalLength != null && $Object.hasOwnProperty.call(message, "payloadTotalLength"))
                            writer.uint32(/* id 9, wireType 0 =*/72).uint64(message.payloadTotalLength);
                        if (message.payloadChunkCount != null && $Object.hasOwnProperty.call(message, "payloadChunkCount"))
                            writer.uint32(/* id 10, wireType 0 =*/80).uint32(message.payloadChunkCount);
                        if (message.payloadChecksumCrc32c != null && $Object.hasOwnProperty.call(message, "payloadChecksumCrc32c"))
                            writer.uint32(/* id 11, wireType 5 =*/93).fixed32(message.payloadChecksumCrc32c);
                        if (message.applicationVersion != null && $Object.hasOwnProperty.call(message, "applicationVersion"))
                            writer.uint32(/* id 12, wireType 0 =*/96).sint64(message.applicationVersion);
                        if (message.deadlineUnixMs != null && $Object.hasOwnProperty.call(message, "deadlineUnixMs") && (typeof message.deadlineUnixMs === "object" ? message.deadlineUnixMs.low || message.deadlineUnixMs.high : message.deadlineUnixMs !== 0))
                            writer.uint32(/* id 13, wireType 0 =*/104).uint64(message.deadlineUnixMs);
                        if (message.$unknowns != null && $Object.hasOwnProperty.call(message, "$unknowns"))
                            for (var i = 0; i < message.$unknowns.length; ++i)
                                writer.raw(message.$unknowns[i]);
                        return writer;
                    };

                    /**
                     * Encodes the specified RelocationPrepare message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.RelocationPrepare.verify|verify} messages.
                     * @function encodeDelimited
                     * @memberof zlink.experiment.service.v1.RelocationPrepare
                     * @static
                     * @param {zlink.experiment.service.v1.RelocationPrepare.$Properties} message RelocationPrepare message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    RelocationPrepare.encodeDelimited = function(message, writer) {
                        return this.encode(message, (writer || $Writer.create()).fork()).ldelim();
                    };

                    /**
                     * Decodes a RelocationPrepare message from the specified reader or buffer.
                     * @function decode
                     * @memberof zlink.experiment.service.v1.RelocationPrepare
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @param {number} [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.RelocationPrepare & zlink.experiment.service.v1.RelocationPrepare.$Shape} RelocationPrepare
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    RelocationPrepare.decode = function (reader, length, _end, _depth, _target) {
                        if (!(reader instanceof $Reader))
                            reader = $Reader.create(reader);
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $Reader.recursionLimit)
                            throw $Error("max depth exceeded");
                        var end, message, value;
                        if (length === $undefined)
                            end = reader.len;
                        else {
                            end = reader.pos + length;
                            if (end > reader.len)
                                throw $RangeError("index out of range");
                            length = reader.len;
                            reader.len = end;
                        }
                        message = _target || new $root.zlink.experiment.service.v1.RelocationPrepare();
                        while (reader.pos < end) {
                            var start = reader.pos;
                            var tag = reader.tag();
                            if (tag === _end) {
                                _end = $undefined;
                                break;
                            }
                            var wireType = tag & 7;
                            switch (tag >>>= 3) {
                            case 1: {
                                    if (wireType !== 2)
                                        break;
                                    message.relocation = $root.zlink.experiment.service.v1.RelocationId.decode(reader, reader.size(), $undefined, _depth + 1, message.relocation);
                                    continue;
                                }
                            case 2: {
                                    if (wireType !== 0)
                                        break;
                                    if (typeof (value = reader.uint64()) === "object" ? value.low || value.high : value !== 0)
                                        message.targetAttemptGeneration = value;
                                    else
                                        delete message.targetAttemptGeneration;
                                    continue;
                                }
                            case 3: {
                                    if (wireType !== 2)
                                        break;
                                    message.coordinator = $root.zlink.experiment.service.v1.RelocationCoordinatorFence.decode(reader, reader.size(), $undefined, _depth + 1, message.coordinator);
                                    continue;
                                }
                            case 4: {
                                    if (wireType !== 2)
                                        break;
                                    message.target = $root.zlink.experiment.service.v1.RelocationTargetFence.decode(reader, reader.size(), $undefined, _depth + 1, message.target);
                                    continue;
                                }
                            case 5: {
                                    if (wireType !== 0)
                                        break;
                                    if (value = reader.int32())
                                        message.initiatorRole = value;
                                    else
                                        delete message.initiatorRole;
                                    continue;
                                }
                            case 6: {
                                    if (wireType !== 2)
                                        break;
                                    message.object = $root.zlink.experiment.service.v1.RelocationObjectIdentity.decode(reader, reader.size(), $undefined, _depth + 1, message.object);
                                    continue;
                                }
                            case 7: {
                                    if (wireType !== 2)
                                        break;
                                    if ((value = reader.bytes()).length)
                                        message.sourceNodeRid = value;
                                    else
                                        delete message.sourceNodeRid;
                                    continue;
                                }
                            case 8: {
                                    if (wireType !== 1)
                                        break;
                                    if (typeof (value = reader.fixed64()) === "object" ? value.low || value.high : value !== 0)
                                        message.sourceNodeGeneration = value;
                                    else
                                        delete message.sourceNodeGeneration;
                                    continue;
                                }
                            case 9: {
                                    if (wireType !== 0)
                                        break;
                                    message.payloadTotalLength = reader.uint64();
                                    message._payloadTotalLength = "payloadTotalLength";
                                    continue;
                                }
                            case 10: {
                                    if (wireType !== 0)
                                        break;
                                    message.payloadChunkCount = reader.uint32();
                                    message._payloadChunkCount = "payloadChunkCount";
                                    continue;
                                }
                            case 11: {
                                    if (wireType !== 5)
                                        break;
                                    message.payloadChecksumCrc32c = reader.fixed32();
                                    message._payloadChecksumCrc32c = "payloadChecksumCrc32c";
                                    continue;
                                }
                            case 12: {
                                    if (wireType !== 0)
                                        break;
                                    message.applicationVersion = reader.sint64();
                                    message._applicationVersion = "applicationVersion";
                                    continue;
                                }
                            case 13: {
                                    if (wireType !== 0)
                                        break;
                                    if (typeof (value = reader.uint64()) === "object" ? value.low || value.high : value !== 0)
                                        message.deadlineUnixMs = value;
                                    else
                                        delete message.deadlineUnixMs;
                                    continue;
                                }
                            }
                            reader.skipType(wireType, _depth, tag);
                            if (!reader.discardUnknown) {
                                $util.makeProp(message, "$unknowns", false);
                                (message.$unknowns || (message.$unknowns = [])).push(reader.raw(start, reader.pos));
                            }
                        }
                        if (length !== $undefined) {
                            if (reader.pos !== end)
                                throw $RangeError("index out of range");
                            reader.len = length;
                        }
                        if (_end !== $undefined)
                            throw $Error("missing end group");
                        return message;
                    };

                    /**
                     * Decodes a RelocationPrepare message from the specified reader or buffer, length delimited.
                     * @function decodeDelimited
                     * @memberof zlink.experiment.service.v1.RelocationPrepare
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.RelocationPrepare & zlink.experiment.service.v1.RelocationPrepare.$Shape} RelocationPrepare
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    RelocationPrepare.decodeDelimited = function(reader) {
                        if (!(reader instanceof $Reader))
                            reader = new $Reader(reader);
                        return this.decode(reader, reader.size());
                    };

                    /**
                     * Verifies a RelocationPrepare message.
                     * @function verify
                     * @memberof zlink.experiment.service.v1.RelocationPrepare
                     * @static
                     * @param {Object.<string,*>} message Plain object to verify
                     * @returns {string|null} `null` if valid, otherwise the reason why it is not
                     */
                    RelocationPrepare.verify = function (message, _depth) {
                        if (typeof message !== "object" || message === null)
                            return "object expected";
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            return "max depth exceeded";
                        var properties = {};
                        if (message.relocation != null && $Object.hasOwnProperty.call(message, "relocation")) {
                            var error = $root.zlink.experiment.service.v1.RelocationId.verify(message.relocation, _depth + 1);
                            if (error)
                                return "relocation." + error;
                        }
                        if (message.targetAttemptGeneration != null && $Object.hasOwnProperty.call(message, "targetAttemptGeneration"))
                            if (!$util.isInteger(message.targetAttemptGeneration) && !(message.targetAttemptGeneration && $util.isInteger(message.targetAttemptGeneration.low) && $util.isInteger(message.targetAttemptGeneration.high)))
                                return "targetAttemptGeneration: integer|Long expected";
                        if (message.coordinator != null && $Object.hasOwnProperty.call(message, "coordinator")) {
                            var error = $root.zlink.experiment.service.v1.RelocationCoordinatorFence.verify(message.coordinator, _depth + 1);
                            if (error)
                                return "coordinator." + error;
                        }
                        if (message.target != null && $Object.hasOwnProperty.call(message, "target")) {
                            var error = $root.zlink.experiment.service.v1.RelocationTargetFence.verify(message.target, _depth + 1);
                            if (error)
                                return "target." + error;
                        }
                        if (message.initiatorRole != null && $Object.hasOwnProperty.call(message, "initiatorRole"))
                            if (typeof message.initiatorRole !== "number" || (message.initiatorRole | 0) !== message.initiatorRole)
                                return "initiatorRole: enum value expected";
                        if (message.object != null && $Object.hasOwnProperty.call(message, "object")) {
                            var error = $root.zlink.experiment.service.v1.RelocationObjectIdentity.verify(message.object, _depth + 1);
                            if (error)
                                return "object." + error;
                        }
                        if (message.sourceNodeRid != null && $Object.hasOwnProperty.call(message, "sourceNodeRid"))
                            if (!(message.sourceNodeRid && typeof message.sourceNodeRid.length === "number" || $util.isString(message.sourceNodeRid)))
                                return "sourceNodeRid: buffer expected";
                        if (message.sourceNodeGeneration != null && $Object.hasOwnProperty.call(message, "sourceNodeGeneration"))
                            if (!$util.isInteger(message.sourceNodeGeneration) && !(message.sourceNodeGeneration && $util.isInteger(message.sourceNodeGeneration.low) && $util.isInteger(message.sourceNodeGeneration.high)))
                                return "sourceNodeGeneration: integer|Long expected";
                        if (message.payloadTotalLength != null && $Object.hasOwnProperty.call(message, "payloadTotalLength")) {
                            properties._payloadTotalLength = 1;
                            if (!$util.isInteger(message.payloadTotalLength) && !(message.payloadTotalLength && $util.isInteger(message.payloadTotalLength.low) && $util.isInteger(message.payloadTotalLength.high)))
                                return "payloadTotalLength: integer|Long expected";
                        }
                        if (message.payloadChunkCount != null && $Object.hasOwnProperty.call(message, "payloadChunkCount")) {
                            properties._payloadChunkCount = 1;
                            if (!$util.isInteger(message.payloadChunkCount))
                                return "payloadChunkCount: integer expected";
                        }
                        if (message.payloadChecksumCrc32c != null && $Object.hasOwnProperty.call(message, "payloadChecksumCrc32c")) {
                            properties._payloadChecksumCrc32c = 1;
                            if (!$util.isInteger(message.payloadChecksumCrc32c))
                                return "payloadChecksumCrc32c: integer expected";
                        }
                        if (message.applicationVersion != null && $Object.hasOwnProperty.call(message, "applicationVersion")) {
                            properties._applicationVersion = 1;
                            if (!$util.isInteger(message.applicationVersion) && !(message.applicationVersion && $util.isInteger(message.applicationVersion.low) && $util.isInteger(message.applicationVersion.high)))
                                return "applicationVersion: integer|Long expected";
                        }
                        if (message.deadlineUnixMs != null && $Object.hasOwnProperty.call(message, "deadlineUnixMs"))
                            if (!$util.isInteger(message.deadlineUnixMs) && !(message.deadlineUnixMs && $util.isInteger(message.deadlineUnixMs.low) && $util.isInteger(message.deadlineUnixMs.high)))
                                return "deadlineUnixMs: integer|Long expected";
                        return null;
                    };

                    /**
                     * Creates a RelocationPrepare message from a plain object. Also converts values to their respective internal types.
                     * @function fromObject
                     * @memberof zlink.experiment.service.v1.RelocationPrepare
                     * @static
                     * @param {Object.<string,*>} object Plain object
                     * @returns {zlink.experiment.service.v1.RelocationPrepare} RelocationPrepare
                     */
                    RelocationPrepare.fromObject = function (object, _depth) {
                        if (object instanceof $root.zlink.experiment.service.v1.RelocationPrepare)
                            return object;
                        if (!$util.isObject(object))
                            throw $TypeError(".zlink.experiment.service.v1.RelocationPrepare: object expected");
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var message = new $root.zlink.experiment.service.v1.RelocationPrepare();
                        if (object.relocation != null) {
                            if (!$util.isObject(object.relocation))
                                throw $TypeError(".zlink.experiment.service.v1.RelocationPrepare.relocation: object expected");
                            message.relocation = $root.zlink.experiment.service.v1.RelocationId.fromObject(object.relocation, _depth + 1);
                        }
                        if (object.targetAttemptGeneration != null)
                            if (typeof object.targetAttemptGeneration === "object" ? object.targetAttemptGeneration.low || object.targetAttemptGeneration.high : $Number(object.targetAttemptGeneration) !== 0)
                                if ($util.Long)
                                    message.targetAttemptGeneration = $util.Long.fromValue(object.targetAttemptGeneration, true);
                                else if (typeof object.targetAttemptGeneration === "string")
                                    message.targetAttemptGeneration = $parseInt(object.targetAttemptGeneration, 10);
                                else if (typeof object.targetAttemptGeneration === "number")
                                    message.targetAttemptGeneration = object.targetAttemptGeneration;
                                else if (typeof object.targetAttemptGeneration === "object")
                                    message.targetAttemptGeneration = new $util.LongBits(object.targetAttemptGeneration.low >>> 0, object.targetAttemptGeneration.high >>> 0).toNumber(true);
                        if (object.coordinator != null) {
                            if (!$util.isObject(object.coordinator))
                                throw $TypeError(".zlink.experiment.service.v1.RelocationPrepare.coordinator: object expected");
                            message.coordinator = $root.zlink.experiment.service.v1.RelocationCoordinatorFence.fromObject(object.coordinator, _depth + 1);
                        }
                        if (object.target != null) {
                            if (!$util.isObject(object.target))
                                throw $TypeError(".zlink.experiment.service.v1.RelocationPrepare.target: object expected");
                            message.target = $root.zlink.experiment.service.v1.RelocationTargetFence.fromObject(object.target, _depth + 1);
                        }
                        if (object.initiatorRole !== 0 && (typeof object.initiatorRole !== "string" || $root.zlink.experiment.service.v1.RelocationRole[object.initiatorRole] !== 0))
                            switch (object.initiatorRole) {
                            case "RELOCATION_ROLE_UNSPECIFIED":
                            case 0:
                                message.initiatorRole = 0;
                                break;
                            case "RELOCATION_ROLE_SOURCE":
                            case 2:
                                message.initiatorRole = 2;
                                break;
                            case "RELOCATION_ROLE_TARGET":
                            case 3:
                                message.initiatorRole = 3;
                                break;
                            case "RELOCATION_ROLE_COORDINATOR":
                            case 4:
                                message.initiatorRole = 4;
                                break;
                            default:
                                if (typeof object.initiatorRole === "number" && (object.initiatorRole | 0) === object.initiatorRole)
                                    message.initiatorRole = object.initiatorRole;
                            }
                        if (object.object != null) {
                            if (!$util.isObject(object.object))
                                throw $TypeError(".zlink.experiment.service.v1.RelocationPrepare.object: object expected");
                            message.object = $root.zlink.experiment.service.v1.RelocationObjectIdentity.fromObject(object.object, _depth + 1);
                        }
                        if (object.sourceNodeRid != null)
                            if (object.sourceNodeRid.length)
                                if (typeof object.sourceNodeRid === "string")
                                    $util.base64.decode(object.sourceNodeRid, message.sourceNodeRid = $util.newBuffer($util.base64.length(object.sourceNodeRid)), 0);
                                else if (object.sourceNodeRid.length >= 0)
                                    message.sourceNodeRid = object.sourceNodeRid;
                        if (object.sourceNodeGeneration != null)
                            if (typeof object.sourceNodeGeneration === "object" ? object.sourceNodeGeneration.low || object.sourceNodeGeneration.high : $Number(object.sourceNodeGeneration) !== 0)
                                if ($util.Long)
                                    message.sourceNodeGeneration = $util.Long.fromValue(object.sourceNodeGeneration, true);
                                else if (typeof object.sourceNodeGeneration === "string")
                                    message.sourceNodeGeneration = $parseInt(object.sourceNodeGeneration, 10);
                                else if (typeof object.sourceNodeGeneration === "number")
                                    message.sourceNodeGeneration = object.sourceNodeGeneration;
                                else if (typeof object.sourceNodeGeneration === "object")
                                    message.sourceNodeGeneration = new $util.LongBits(object.sourceNodeGeneration.low >>> 0, object.sourceNodeGeneration.high >>> 0).toNumber(true);
                        if (object.payloadTotalLength != null)
                            if ($util.Long)
                                message.payloadTotalLength = $util.Long.fromValue(object.payloadTotalLength, true);
                            else if (typeof object.payloadTotalLength === "string")
                                message.payloadTotalLength = $parseInt(object.payloadTotalLength, 10);
                            else if (typeof object.payloadTotalLength === "number")
                                message.payloadTotalLength = object.payloadTotalLength;
                            else if (typeof object.payloadTotalLength === "object")
                                message.payloadTotalLength = new $util.LongBits(object.payloadTotalLength.low >>> 0, object.payloadTotalLength.high >>> 0).toNumber(true);
                        if (object.payloadChunkCount != null)
                            message.payloadChunkCount = object.payloadChunkCount >>> 0;
                        if (object.payloadChecksumCrc32c != null)
                            message.payloadChecksumCrc32c = object.payloadChecksumCrc32c >>> 0;
                        if (object.applicationVersion != null)
                            if ($util.Long)
                                message.applicationVersion = $util.Long.fromValue(object.applicationVersion, false);
                            else if (typeof object.applicationVersion === "string")
                                message.applicationVersion = $parseInt(object.applicationVersion, 10);
                            else if (typeof object.applicationVersion === "number")
                                message.applicationVersion = object.applicationVersion;
                            else if (typeof object.applicationVersion === "object")
                                message.applicationVersion = new $util.LongBits(object.applicationVersion.low >>> 0, object.applicationVersion.high >>> 0).toNumber();
                        if (object.deadlineUnixMs != null)
                            if (typeof object.deadlineUnixMs === "object" ? object.deadlineUnixMs.low || object.deadlineUnixMs.high : $Number(object.deadlineUnixMs) !== 0)
                                if ($util.Long)
                                    message.deadlineUnixMs = $util.Long.fromValue(object.deadlineUnixMs, true);
                                else if (typeof object.deadlineUnixMs === "string")
                                    message.deadlineUnixMs = $parseInt(object.deadlineUnixMs, 10);
                                else if (typeof object.deadlineUnixMs === "number")
                                    message.deadlineUnixMs = object.deadlineUnixMs;
                                else if (typeof object.deadlineUnixMs === "object")
                                    message.deadlineUnixMs = new $util.LongBits(object.deadlineUnixMs.low >>> 0, object.deadlineUnixMs.high >>> 0).toNumber(true);
                        return message;
                    };

                    /**
                     * Creates a plain object from a RelocationPrepare message. Also converts values to other types if specified.
                     * @function toObject
                     * @memberof zlink.experiment.service.v1.RelocationPrepare
                     * @static
                     * @param {zlink.experiment.service.v1.RelocationPrepare} message RelocationPrepare
                     * @param {$protobuf.IConversionOptions} [options] Conversion options
                     * @returns {Object.<string,*>} Plain object
                     */
                    RelocationPrepare.toObject = function (message, options, _depth) {
                        if (!options)
                            options = {};
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var object = {};
                        if (options.defaults) {
                            object.relocation = null;
                            if ($util.Long) {
                                var long = new $util.Long(0, 0, true);
                                object.targetAttemptGeneration = options.longs === $String ? long.toString() : options.longs === $Number ? long.toNumber() : typeof $BigInt !== "undefined" && options.longs === $BigInt ? long.toBigInt() : long;
                            } else
                                object.targetAttemptGeneration = options.longs === $String ? "0" : typeof $BigInt !== "undefined" && options.longs === $BigInt ? $BigInt("0") : 0;
                            object.coordinator = null;
                            object.target = null;
                            object.initiatorRole = options.enums === $String ? "RELOCATION_ROLE_UNSPECIFIED" : 0;
                            object.object = null;
                            if (options.bytes === $String)
                                object.sourceNodeRid = "";
                            else {
                                object.sourceNodeRid = [];
                                if (options.bytes !== $Array)
                                    object.sourceNodeRid = $util.newBuffer(object.sourceNodeRid);
                            }
                            if ($util.Long) {
                                var long = new $util.Long(0, 0, true);
                                object.sourceNodeGeneration = options.longs === $String ? long.toString() : options.longs === $Number ? long.toNumber() : typeof $BigInt !== "undefined" && options.longs === $BigInt ? long.toBigInt() : long;
                            } else
                                object.sourceNodeGeneration = options.longs === $String ? "0" : typeof $BigInt !== "undefined" && options.longs === $BigInt ? $BigInt("0") : 0;
                            if ($util.Long) {
                                var long = new $util.Long(0, 0, true);
                                object.deadlineUnixMs = options.longs === $String ? long.toString() : options.longs === $Number ? long.toNumber() : typeof $BigInt !== "undefined" && options.longs === $BigInt ? long.toBigInt() : long;
                            } else
                                object.deadlineUnixMs = options.longs === $String ? "0" : typeof $BigInt !== "undefined" && options.longs === $BigInt ? $BigInt("0") : 0;
                        }
                        if (message.relocation != null && $Object.hasOwnProperty.call(message, "relocation"))
                            object.relocation = $root.zlink.experiment.service.v1.RelocationId.toObject(message.relocation, options, _depth + 1);
                        if (message.targetAttemptGeneration != null && $Object.hasOwnProperty.call(message, "targetAttemptGeneration"))
                            if (typeof $BigInt !== "undefined" && options.longs === $BigInt)
                                object.targetAttemptGeneration = typeof message.targetAttemptGeneration === "number" ? $BigInt(message.targetAttemptGeneration) : $util.Long.fromBits(message.targetAttemptGeneration.low >>> 0, message.targetAttemptGeneration.high >>> 0, true).toBigInt();
                            else if (typeof message.targetAttemptGeneration === "number")
                                object.targetAttemptGeneration = options.longs === $String ? $String(message.targetAttemptGeneration) : message.targetAttemptGeneration;
                            else
                                object.targetAttemptGeneration = options.longs === $String ? $util.Long.prototype.toString.call(message.targetAttemptGeneration) : options.longs === $Number ? new $util.LongBits(message.targetAttemptGeneration.low >>> 0, message.targetAttemptGeneration.high >>> 0).toNumber(true) : message.targetAttemptGeneration;
                        if (message.coordinator != null && $Object.hasOwnProperty.call(message, "coordinator"))
                            object.coordinator = $root.zlink.experiment.service.v1.RelocationCoordinatorFence.toObject(message.coordinator, options, _depth + 1);
                        if (message.target != null && $Object.hasOwnProperty.call(message, "target"))
                            object.target = $root.zlink.experiment.service.v1.RelocationTargetFence.toObject(message.target, options, _depth + 1);
                        if (message.initiatorRole != null && $Object.hasOwnProperty.call(message, "initiatorRole"))
                            object.initiatorRole = options.enums === $String ? $root.zlink.experiment.service.v1.RelocationRole[message.initiatorRole] === $undefined ? message.initiatorRole : $root.zlink.experiment.service.v1.RelocationRole[message.initiatorRole] : message.initiatorRole;
                        if (message.object != null && $Object.hasOwnProperty.call(message, "object"))
                            object.object = $root.zlink.experiment.service.v1.RelocationObjectIdentity.toObject(message.object, options, _depth + 1);
                        if (message.sourceNodeRid != null && $Object.hasOwnProperty.call(message, "sourceNodeRid"))
                            object.sourceNodeRid = options.bytes === $String ? $util.base64.encode(message.sourceNodeRid, 0, message.sourceNodeRid.length) : options.bytes === $Array ? $Array.prototype.slice.call(message.sourceNodeRid) : message.sourceNodeRid;
                        if (message.sourceNodeGeneration != null && $Object.hasOwnProperty.call(message, "sourceNodeGeneration"))
                            if (typeof $BigInt !== "undefined" && options.longs === $BigInt)
                                object.sourceNodeGeneration = typeof message.sourceNodeGeneration === "number" ? $BigInt(message.sourceNodeGeneration) : $util.Long.fromBits(message.sourceNodeGeneration.low >>> 0, message.sourceNodeGeneration.high >>> 0, true).toBigInt();
                            else if (typeof message.sourceNodeGeneration === "number")
                                object.sourceNodeGeneration = options.longs === $String ? $String(message.sourceNodeGeneration) : message.sourceNodeGeneration;
                            else
                                object.sourceNodeGeneration = options.longs === $String ? $util.Long.prototype.toString.call(message.sourceNodeGeneration) : options.longs === $Number ? new $util.LongBits(message.sourceNodeGeneration.low >>> 0, message.sourceNodeGeneration.high >>> 0).toNumber(true) : message.sourceNodeGeneration;
                        if (message.payloadTotalLength != null && $Object.hasOwnProperty.call(message, "payloadTotalLength"))
                            if (typeof $BigInt !== "undefined" && options.longs === $BigInt)
                                object.payloadTotalLength = typeof message.payloadTotalLength === "number" ? $BigInt(message.payloadTotalLength) : $util.Long.fromBits(message.payloadTotalLength.low >>> 0, message.payloadTotalLength.high >>> 0, true).toBigInt();
                            else if (typeof message.payloadTotalLength === "number")
                                object.payloadTotalLength = options.longs === $String ? $String(message.payloadTotalLength) : message.payloadTotalLength;
                            else
                                object.payloadTotalLength = options.longs === $String ? $util.Long.prototype.toString.call(message.payloadTotalLength) : options.longs === $Number ? new $util.LongBits(message.payloadTotalLength.low >>> 0, message.payloadTotalLength.high >>> 0).toNumber(true) : message.payloadTotalLength;
                        if (message.payloadChunkCount != null && $Object.hasOwnProperty.call(message, "payloadChunkCount"))
                            object.payloadChunkCount = message.payloadChunkCount;
                        if (message.payloadChecksumCrc32c != null && $Object.hasOwnProperty.call(message, "payloadChecksumCrc32c"))
                            object.payloadChecksumCrc32c = message.payloadChecksumCrc32c;
                        if (message.applicationVersion != null && $Object.hasOwnProperty.call(message, "applicationVersion"))
                            if (typeof $BigInt !== "undefined" && options.longs === $BigInt)
                                object.applicationVersion = typeof message.applicationVersion === "number" ? $BigInt(message.applicationVersion) : $util.Long.fromBits(message.applicationVersion.low >>> 0, message.applicationVersion.high >>> 0, false).toBigInt();
                            else if (typeof message.applicationVersion === "number")
                                object.applicationVersion = options.longs === $String ? $String(message.applicationVersion) : message.applicationVersion;
                            else
                                object.applicationVersion = options.longs === $String ? $util.Long.prototype.toString.call(message.applicationVersion) : options.longs === $Number ? new $util.LongBits(message.applicationVersion.low >>> 0, message.applicationVersion.high >>> 0).toNumber() : message.applicationVersion;
                        if (message.deadlineUnixMs != null && $Object.hasOwnProperty.call(message, "deadlineUnixMs"))
                            if (typeof $BigInt !== "undefined" && options.longs === $BigInt)
                                object.deadlineUnixMs = typeof message.deadlineUnixMs === "number" ? $BigInt(message.deadlineUnixMs) : $util.Long.fromBits(message.deadlineUnixMs.low >>> 0, message.deadlineUnixMs.high >>> 0, true).toBigInt();
                            else if (typeof message.deadlineUnixMs === "number")
                                object.deadlineUnixMs = options.longs === $String ? $String(message.deadlineUnixMs) : message.deadlineUnixMs;
                            else
                                object.deadlineUnixMs = options.longs === $String ? $util.Long.prototype.toString.call(message.deadlineUnixMs) : options.longs === $Number ? new $util.LongBits(message.deadlineUnixMs.low >>> 0, message.deadlineUnixMs.high >>> 0).toNumber(true) : message.deadlineUnixMs;
                        return object;
                    };

                    /**
                     * Converts this RelocationPrepare to JSON.
                     * @function toJSON
                     * @memberof zlink.experiment.service.v1.RelocationPrepare
                     * @instance
                     * @returns {Object.<string,*>} JSON object
                     */
                    RelocationPrepare.prototype.toJSON = function() {
                        return RelocationPrepare.toObject(this, $protobuf.util.toJSONOptions);
                    };

                    /**
                     * Gets the type url for RelocationPrepare
                     * @function getTypeUrl
                     * @memberof zlink.experiment.service.v1.RelocationPrepare
                     * @static
                     * @param {string} [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns {string} The type url
                     */
                    RelocationPrepare.getTypeUrl = function(prefix) {
                        if (prefix === $undefined)
                            prefix = "type.googleapis.com";
                        return prefix + "/zlink.experiment.service.v1.RelocationPrepare";
                    };

                    return RelocationPrepare;
                })();

                v1.Hello = (function() {

                    /**
                     * Properties of a Hello.
                     * @typedef {Object} zlink.experiment.service.v1.Hello.$Properties
                     * @property {zlink.experiment.service.v1.RouteMeshAdmission.$Properties|null} [routeMesh] Hello routeMesh
                     * @property {zlink.experiment.service.v1.ClientServerAdmission.$Properties|null} [clientServer] Hello clientServer
                     * @property {"routeMesh"|"clientServer"} [admission] Hello admission
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */

                    /**
                     * Properties of a Hello.
                     * @memberof zlink.experiment.service.v1
                     * @interface IHello
                     * @augments zlink.experiment.service.v1.Hello.$Properties
                     * @deprecated Use zlink.experiment.service.v1.Hello.$Properties instead.
                     */

                    /**
                     * Narrowed shape of a Hello.
                     * @typedef {{
                     *   routeMesh?: zlink.experiment.service.v1.RouteMeshAdmission.$Shape|null;
                     *   clientServer?: zlink.experiment.service.v1.ClientServerAdmission.$Shape|null;
                     *   $unknowns?: Array.<Uint8Array>;
                     * } & (
                     *   ({ admission?: undefined; routeMesh?: null; clientServer?: null }|{ admission?: "routeMesh"; routeMesh: zlink.experiment.service.v1.RouteMeshAdmission.$Shape; clientServer?: null }|{ admission?: "clientServer"; routeMesh?: null; clientServer: zlink.experiment.service.v1.ClientServerAdmission.$Shape })
                     * )} zlink.experiment.service.v1.Hello.$Shape
                     */

                    /**
                     * Constructs a new Hello.
                     * @memberof zlink.experiment.service.v1
                     * @classdesc Represents a Hello.
                     * @constructor
                     * @param {zlink.experiment.service.v1.Hello.$Properties=} [properties] Properties to set
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */
                    var Hello = function (properties) {
                        if (properties)
                            for (var keys = $Object.keys(properties), i = 0; i < keys.length; ++i)
                                if (properties[keys[i]] != null && keys[i] !== "__proto__")
                                    this[keys[i]] = properties[keys[i]];
                    };

                    /**
                     * Hello routeMesh.
                     * @member {zlink.experiment.service.v1.RouteMeshAdmission.$Properties|null|undefined} routeMesh
                     * @memberof zlink.experiment.service.v1.Hello
                     * @instance
                     */
                    Hello.prototype.routeMesh = null;

                    /**
                     * Hello clientServer.
                     * @member {zlink.experiment.service.v1.ClientServerAdmission.$Properties|null|undefined} clientServer
                     * @memberof zlink.experiment.service.v1.Hello
                     * @instance
                     */
                    Hello.prototype.clientServer = null;

                    // OneOf field names bound to virtual getters and setters
                    var $oneOfFields;

                    /**
                     * Hello admission.
                     * @member {"routeMesh"|"clientServer"|undefined} admission
                     * @memberof zlink.experiment.service.v1.Hello
                     * @instance
                     */
                    $Object.defineProperty(Hello.prototype, "admission", {
                        get: $util.oneOfGetter($oneOfFields = ["routeMesh", "clientServer"]),
                        set: $util.oneOfSetter($oneOfFields)
                    });

                    /**
                     * Creates a new Hello instance using the specified properties.
                     * @function create
                     * @memberof zlink.experiment.service.v1.Hello
                     * @static
                     * @param {zlink.experiment.service.v1.Hello.$Properties=} [properties] Properties to set
                     * @returns {zlink.experiment.service.v1.Hello} Hello instance
                     * @type {{
                     *   (properties: zlink.experiment.service.v1.Hello.$Shape): zlink.experiment.service.v1.Hello & zlink.experiment.service.v1.Hello.$Shape;
                     *   (properties?: zlink.experiment.service.v1.Hello.$Properties): zlink.experiment.service.v1.Hello;
                     * }}
                     */
                    Hello.create = function(properties) {
                        return new Hello(properties);
                    };

                    /**
                     * Encodes the specified Hello message. Does not implicitly {@link zlink.experiment.service.v1.Hello.verify|verify} messages.
                     * @function encode
                     * @memberof zlink.experiment.service.v1.Hello
                     * @static
                     * @param {zlink.experiment.service.v1.Hello.$Properties} message Hello message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    Hello.encode = function (message, writer, _depth) {
                        if (!writer)
                            writer = $Writer.create();
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        if (message.routeMesh != null && $Object.hasOwnProperty.call(message, "routeMesh"))
                            $root.zlink.experiment.service.v1.RouteMeshAdmission.encode(message.routeMesh, writer.uint32(/* id 1, wireType 2 =*/10).fork(), _depth + 1).ldelim();
                        if (message.clientServer != null && $Object.hasOwnProperty.call(message, "clientServer"))
                            $root.zlink.experiment.service.v1.ClientServerAdmission.encode(message.clientServer, writer.uint32(/* id 2, wireType 2 =*/18).fork(), _depth + 1).ldelim();
                        if (message.$unknowns != null && $Object.hasOwnProperty.call(message, "$unknowns"))
                            for (var i = 0; i < message.$unknowns.length; ++i)
                                writer.raw(message.$unknowns[i]);
                        return writer;
                    };

                    /**
                     * Encodes the specified Hello message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.Hello.verify|verify} messages.
                     * @function encodeDelimited
                     * @memberof zlink.experiment.service.v1.Hello
                     * @static
                     * @param {zlink.experiment.service.v1.Hello.$Properties} message Hello message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    Hello.encodeDelimited = function(message, writer) {
                        return this.encode(message, (writer || $Writer.create()).fork()).ldelim();
                    };

                    /**
                     * Decodes a Hello message from the specified reader or buffer.
                     * @function decode
                     * @memberof zlink.experiment.service.v1.Hello
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @param {number} [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.Hello & zlink.experiment.service.v1.Hello.$Shape} Hello
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    Hello.decode = function (reader, length, _end, _depth, _target) {
                        if (!(reader instanceof $Reader))
                            reader = $Reader.create(reader);
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $Reader.recursionLimit)
                            throw $Error("max depth exceeded");
                        var end, message;
                        if (length === $undefined)
                            end = reader.len;
                        else {
                            end = reader.pos + length;
                            if (end > reader.len)
                                throw $RangeError("index out of range");
                            length = reader.len;
                            reader.len = end;
                        }
                        message = _target || new $root.zlink.experiment.service.v1.Hello();
                        while (reader.pos < end) {
                            var start = reader.pos;
                            var tag = reader.tag();
                            if (tag === _end) {
                                _end = $undefined;
                                break;
                            }
                            var wireType = tag & 7;
                            switch (tag >>>= 3) {
                            case 1: {
                                    if (wireType !== 2)
                                        break;
                                    message.routeMesh = $root.zlink.experiment.service.v1.RouteMeshAdmission.decode(reader, reader.size(), $undefined, _depth + 1, message.routeMesh);
                                    message.admission = "routeMesh";
                                    continue;
                                }
                            case 2: {
                                    if (wireType !== 2)
                                        break;
                                    message.clientServer = $root.zlink.experiment.service.v1.ClientServerAdmission.decode(reader, reader.size(), $undefined, _depth + 1, message.clientServer);
                                    message.admission = "clientServer";
                                    continue;
                                }
                            }
                            reader.skipType(wireType, _depth, tag);
                            if (!reader.discardUnknown) {
                                $util.makeProp(message, "$unknowns", false);
                                (message.$unknowns || (message.$unknowns = [])).push(reader.raw(start, reader.pos));
                            }
                        }
                        if (length !== $undefined) {
                            if (reader.pos !== end)
                                throw $RangeError("index out of range");
                            reader.len = length;
                        }
                        if (_end !== $undefined)
                            throw $Error("missing end group");
                        return message;
                    };

                    /**
                     * Decodes a Hello message from the specified reader or buffer, length delimited.
                     * @function decodeDelimited
                     * @memberof zlink.experiment.service.v1.Hello
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.Hello & zlink.experiment.service.v1.Hello.$Shape} Hello
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    Hello.decodeDelimited = function(reader) {
                        if (!(reader instanceof $Reader))
                            reader = new $Reader(reader);
                        return this.decode(reader, reader.size());
                    };

                    /**
                     * Verifies a Hello message.
                     * @function verify
                     * @memberof zlink.experiment.service.v1.Hello
                     * @static
                     * @param {Object.<string,*>} message Plain object to verify
                     * @returns {string|null} `null` if valid, otherwise the reason why it is not
                     */
                    Hello.verify = function (message, _depth) {
                        if (typeof message !== "object" || message === null)
                            return "object expected";
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            return "max depth exceeded";
                        var properties = {};
                        if (message.routeMesh != null && $Object.hasOwnProperty.call(message, "routeMesh")) {
                            properties.admission = 1;
                            {
                                var error = $root.zlink.experiment.service.v1.RouteMeshAdmission.verify(message.routeMesh, _depth + 1);
                                if (error)
                                    return "routeMesh." + error;
                            }
                        }
                        if (message.clientServer != null && $Object.hasOwnProperty.call(message, "clientServer")) {
                            if (properties.admission === 1)
                                return "admission: multiple values";
                            properties.admission = 1;
                            {
                                var error = $root.zlink.experiment.service.v1.ClientServerAdmission.verify(message.clientServer, _depth + 1);
                                if (error)
                                    return "clientServer." + error;
                            }
                        }
                        return null;
                    };

                    /**
                     * Creates a Hello message from a plain object. Also converts values to their respective internal types.
                     * @function fromObject
                     * @memberof zlink.experiment.service.v1.Hello
                     * @static
                     * @param {Object.<string,*>} object Plain object
                     * @returns {zlink.experiment.service.v1.Hello} Hello
                     */
                    Hello.fromObject = function (object, _depth) {
                        if (object instanceof $root.zlink.experiment.service.v1.Hello)
                            return object;
                        if (!$util.isObject(object))
                            throw $TypeError(".zlink.experiment.service.v1.Hello: object expected");
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var message = new $root.zlink.experiment.service.v1.Hello();
                        if (object.routeMesh != null) {
                            if (!$util.isObject(object.routeMesh))
                                throw $TypeError(".zlink.experiment.service.v1.Hello.routeMesh: object expected");
                            message.routeMesh = $root.zlink.experiment.service.v1.RouteMeshAdmission.fromObject(object.routeMesh, _depth + 1);
                        }
                        if (object.clientServer != null) {
                            if (!$util.isObject(object.clientServer))
                                throw $TypeError(".zlink.experiment.service.v1.Hello.clientServer: object expected");
                            message.clientServer = $root.zlink.experiment.service.v1.ClientServerAdmission.fromObject(object.clientServer, _depth + 1);
                        }
                        return message;
                    };

                    /**
                     * Creates a plain object from a Hello message. Also converts values to other types if specified.
                     * @function toObject
                     * @memberof zlink.experiment.service.v1.Hello
                     * @static
                     * @param {zlink.experiment.service.v1.Hello} message Hello
                     * @param {$protobuf.IConversionOptions} [options] Conversion options
                     * @returns {Object.<string,*>} Plain object
                     */
                    Hello.toObject = function (message, options, _depth) {
                        if (!options)
                            options = {};
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var object = {};
                        if (message.routeMesh != null && $Object.hasOwnProperty.call(message, "routeMesh")) {
                            object.routeMesh = $root.zlink.experiment.service.v1.RouteMeshAdmission.toObject(message.routeMesh, options, _depth + 1);
                            if (options.oneofs)
                                object.admission = "routeMesh";
                        }
                        if (message.clientServer != null && $Object.hasOwnProperty.call(message, "clientServer")) {
                            object.clientServer = $root.zlink.experiment.service.v1.ClientServerAdmission.toObject(message.clientServer, options, _depth + 1);
                            if (options.oneofs)
                                object.admission = "clientServer";
                        }
                        return object;
                    };

                    /**
                     * Converts this Hello to JSON.
                     * @function toJSON
                     * @memberof zlink.experiment.service.v1.Hello
                     * @instance
                     * @returns {Object.<string,*>} JSON object
                     */
                    Hello.prototype.toJSON = function() {
                        return Hello.toObject(this, $protobuf.util.toJSONOptions);
                    };

                    /**
                     * Gets the type url for Hello
                     * @function getTypeUrl
                     * @memberof zlink.experiment.service.v1.Hello
                     * @static
                     * @param {string} [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns {string} The type url
                     */
                    Hello.getTypeUrl = function(prefix) {
                        if (prefix === $undefined)
                            prefix = "type.googleapis.com";
                        return prefix + "/zlink.experiment.service.v1.Hello";
                    };

                    return Hello;
                })();

                v1.RouteMeshAdmission = (function() {

                    /**
                     * Properties of a RouteMeshAdmission.
                     * @typedef {Object} zlink.experiment.service.v1.RouteMeshAdmission.$Properties
                     * @property {string|null} [meshName] RouteMeshAdmission meshName
                     * @property {string|null} [securityIdentity] RouteMeshAdmission securityIdentity
                     * @property {number|Long|null} [lifecycleGeneration] RouteMeshAdmission lifecycleGeneration
                     * @property {number|Long|null} [descriptorRevision] RouteMeshAdmission descriptorRevision
                     * @property {string|null} [advertisedEndpoint] RouteMeshAdmission advertisedEndpoint
                     * @property {Array.<zlink.experiment.service.v1.ChannelEntry.$Properties>|null} [channels] RouteMeshAdmission channels
                     * @property {zlink.experiment.service.v1.DescriptorExtension.$Properties|null} [extension] RouteMeshAdmission extension
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */

                    /**
                     * Properties of a RouteMeshAdmission.
                     * @memberof zlink.experiment.service.v1
                     * @interface IRouteMeshAdmission
                     * @augments zlink.experiment.service.v1.RouteMeshAdmission.$Properties
                     * @deprecated Use zlink.experiment.service.v1.RouteMeshAdmission.$Properties instead.
                     */

                    /**
                     * Shape of a RouteMeshAdmission.
                     * @typedef {zlink.experiment.service.v1.RouteMeshAdmission.$Properties} zlink.experiment.service.v1.RouteMeshAdmission.$Shape
                     */

                    /**
                     * Constructs a new RouteMeshAdmission.
                     * @memberof zlink.experiment.service.v1
                     * @classdesc Represents a RouteMeshAdmission.
                     * @constructor
                     * @param {zlink.experiment.service.v1.RouteMeshAdmission.$Properties=} [properties] Properties to set
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */
                    var RouteMeshAdmission = function (properties) {
                        this.channels = [];
                        if (properties)
                            for (var keys = $Object.keys(properties), i = 0; i < keys.length; ++i)
                                if (properties[keys[i]] != null && keys[i] !== "__proto__")
                                    this[keys[i]] = properties[keys[i]];
                    };

                    /**
                     * RouteMeshAdmission meshName.
                     * @member {string} meshName
                     * @memberof zlink.experiment.service.v1.RouteMeshAdmission
                     * @instance
                     */
                    RouteMeshAdmission.prototype.meshName = "";

                    /**
                     * RouteMeshAdmission securityIdentity.
                     * @member {string} securityIdentity
                     * @memberof zlink.experiment.service.v1.RouteMeshAdmission
                     * @instance
                     */
                    RouteMeshAdmission.prototype.securityIdentity = "";

                    /**
                     * RouteMeshAdmission lifecycleGeneration.
                     * @member {number|Long} lifecycleGeneration
                     * @memberof zlink.experiment.service.v1.RouteMeshAdmission
                     * @instance
                     */
                    RouteMeshAdmission.prototype.lifecycleGeneration = $util.Long ? $util.Long.fromBits(0,0,true) : 0;

                    /**
                     * RouteMeshAdmission descriptorRevision.
                     * @member {number|Long} descriptorRevision
                     * @memberof zlink.experiment.service.v1.RouteMeshAdmission
                     * @instance
                     */
                    RouteMeshAdmission.prototype.descriptorRevision = $util.Long ? $util.Long.fromBits(0,0,true) : 0;

                    /**
                     * RouteMeshAdmission advertisedEndpoint.
                     * @member {string} advertisedEndpoint
                     * @memberof zlink.experiment.service.v1.RouteMeshAdmission
                     * @instance
                     */
                    RouteMeshAdmission.prototype.advertisedEndpoint = "";

                    /**
                     * RouteMeshAdmission channels.
                     * @member {Array.<zlink.experiment.service.v1.ChannelEntry.$Properties>} channels
                     * @memberof zlink.experiment.service.v1.RouteMeshAdmission
                     * @instance
                     */
                    RouteMeshAdmission.prototype.channels = $util.emptyArray;

                    /**
                     * RouteMeshAdmission extension.
                     * @member {zlink.experiment.service.v1.DescriptorExtension.$Properties|null|undefined} extension
                     * @memberof zlink.experiment.service.v1.RouteMeshAdmission
                     * @instance
                     */
                    RouteMeshAdmission.prototype.extension = null;

                    /**
                     * Creates a new RouteMeshAdmission instance using the specified properties.
                     * @function create
                     * @memberof zlink.experiment.service.v1.RouteMeshAdmission
                     * @static
                     * @param {zlink.experiment.service.v1.RouteMeshAdmission.$Properties=} [properties] Properties to set
                     * @returns {zlink.experiment.service.v1.RouteMeshAdmission} RouteMeshAdmission instance
                     * @type {{
                     *   (properties: zlink.experiment.service.v1.RouteMeshAdmission.$Shape): zlink.experiment.service.v1.RouteMeshAdmission & zlink.experiment.service.v1.RouteMeshAdmission.$Shape;
                     *   (properties?: zlink.experiment.service.v1.RouteMeshAdmission.$Properties): zlink.experiment.service.v1.RouteMeshAdmission;
                     * }}
                     */
                    RouteMeshAdmission.create = function(properties) {
                        return new RouteMeshAdmission(properties);
                    };

                    /**
                     * Encodes the specified RouteMeshAdmission message. Does not implicitly {@link zlink.experiment.service.v1.RouteMeshAdmission.verify|verify} messages.
                     * @function encode
                     * @memberof zlink.experiment.service.v1.RouteMeshAdmission
                     * @static
                     * @param {zlink.experiment.service.v1.RouteMeshAdmission.$Properties} message RouteMeshAdmission message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    RouteMeshAdmission.encode = function (message, writer, _depth) {
                        if (!writer)
                            writer = $Writer.create();
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        if (message.meshName != null && $Object.hasOwnProperty.call(message, "meshName") && message.meshName !== "")
                            writer.uint32(/* id 1, wireType 2 =*/10).string(message.meshName);
                        if (message.securityIdentity != null && $Object.hasOwnProperty.call(message, "securityIdentity") && message.securityIdentity !== "")
                            writer.uint32(/* id 2, wireType 2 =*/18).string(message.securityIdentity);
                        if (message.lifecycleGeneration != null && $Object.hasOwnProperty.call(message, "lifecycleGeneration") && (typeof message.lifecycleGeneration === "object" ? message.lifecycleGeneration.low || message.lifecycleGeneration.high : message.lifecycleGeneration !== 0))
                            writer.uint32(/* id 3, wireType 1 =*/25).fixed64(message.lifecycleGeneration);
                        if (message.descriptorRevision != null && $Object.hasOwnProperty.call(message, "descriptorRevision") && (typeof message.descriptorRevision === "object" ? message.descriptorRevision.low || message.descriptorRevision.high : message.descriptorRevision !== 0))
                            writer.uint32(/* id 4, wireType 1 =*/33).fixed64(message.descriptorRevision);
                        if (message.advertisedEndpoint != null && $Object.hasOwnProperty.call(message, "advertisedEndpoint") && message.advertisedEndpoint !== "")
                            writer.uint32(/* id 5, wireType 2 =*/42).string(message.advertisedEndpoint);
                        if (message.channels != null && message.channels.length)
                            for (var i = 0; i < message.channels.length; ++i)
                                $root.zlink.experiment.service.v1.ChannelEntry.encode(message.channels[i], writer.uint32(/* id 6, wireType 2 =*/50).fork(), _depth + 1).ldelim();
                        if (message.extension != null && $Object.hasOwnProperty.call(message, "extension"))
                            $root.zlink.experiment.service.v1.DescriptorExtension.encode(message.extension, writer.uint32(/* id 7, wireType 2 =*/58).fork(), _depth + 1).ldelim();
                        if (message.$unknowns != null && $Object.hasOwnProperty.call(message, "$unknowns"))
                            for (var i = 0; i < message.$unknowns.length; ++i)
                                writer.raw(message.$unknowns[i]);
                        return writer;
                    };

                    /**
                     * Encodes the specified RouteMeshAdmission message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.RouteMeshAdmission.verify|verify} messages.
                     * @function encodeDelimited
                     * @memberof zlink.experiment.service.v1.RouteMeshAdmission
                     * @static
                     * @param {zlink.experiment.service.v1.RouteMeshAdmission.$Properties} message RouteMeshAdmission message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    RouteMeshAdmission.encodeDelimited = function(message, writer) {
                        return this.encode(message, (writer || $Writer.create()).fork()).ldelim();
                    };

                    /**
                     * Decodes a RouteMeshAdmission message from the specified reader or buffer.
                     * @function decode
                     * @memberof zlink.experiment.service.v1.RouteMeshAdmission
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @param {number} [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.RouteMeshAdmission & zlink.experiment.service.v1.RouteMeshAdmission.$Shape} RouteMeshAdmission
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    RouteMeshAdmission.decode = function (reader, length, _end, _depth, _target) {
                        if (!(reader instanceof $Reader))
                            reader = $Reader.create(reader);
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $Reader.recursionLimit)
                            throw $Error("max depth exceeded");
                        var end, message, value;
                        if (length === $undefined)
                            end = reader.len;
                        else {
                            end = reader.pos + length;
                            if (end > reader.len)
                                throw $RangeError("index out of range");
                            length = reader.len;
                            reader.len = end;
                        }
                        message = _target || new $root.zlink.experiment.service.v1.RouteMeshAdmission();
                        while (reader.pos < end) {
                            var start = reader.pos;
                            var tag = reader.tag();
                            if (tag === _end) {
                                _end = $undefined;
                                break;
                            }
                            var wireType = tag & 7;
                            switch (tag >>>= 3) {
                            case 1: {
                                    if (wireType !== 2)
                                        break;
                                    if ((value = reader.stringVerify()).length)
                                        message.meshName = value;
                                    else
                                        delete message.meshName;
                                    continue;
                                }
                            case 2: {
                                    if (wireType !== 2)
                                        break;
                                    if ((value = reader.stringVerify()).length)
                                        message.securityIdentity = value;
                                    else
                                        delete message.securityIdentity;
                                    continue;
                                }
                            case 3: {
                                    if (wireType !== 1)
                                        break;
                                    if (typeof (value = reader.fixed64()) === "object" ? value.low || value.high : value !== 0)
                                        message.lifecycleGeneration = value;
                                    else
                                        delete message.lifecycleGeneration;
                                    continue;
                                }
                            case 4: {
                                    if (wireType !== 1)
                                        break;
                                    if (typeof (value = reader.fixed64()) === "object" ? value.low || value.high : value !== 0)
                                        message.descriptorRevision = value;
                                    else
                                        delete message.descriptorRevision;
                                    continue;
                                }
                            case 5: {
                                    if (wireType !== 2)
                                        break;
                                    if ((value = reader.stringVerify()).length)
                                        message.advertisedEndpoint = value;
                                    else
                                        delete message.advertisedEndpoint;
                                    continue;
                                }
                            case 6: {
                                    if (wireType !== 2)
                                        break;
                                    if (!(message.channels && message.channels.length))
                                        message.channels = [];
                                    message.channels.push($root.zlink.experiment.service.v1.ChannelEntry.decode(reader, reader.size(), $undefined, _depth + 1));
                                    continue;
                                }
                            case 7: {
                                    if (wireType !== 2)
                                        break;
                                    message.extension = $root.zlink.experiment.service.v1.DescriptorExtension.decode(reader, reader.size(), $undefined, _depth + 1, message.extension);
                                    continue;
                                }
                            }
                            reader.skipType(wireType, _depth, tag);
                            if (!reader.discardUnknown) {
                                $util.makeProp(message, "$unknowns", false);
                                (message.$unknowns || (message.$unknowns = [])).push(reader.raw(start, reader.pos));
                            }
                        }
                        if (length !== $undefined) {
                            if (reader.pos !== end)
                                throw $RangeError("index out of range");
                            reader.len = length;
                        }
                        if (_end !== $undefined)
                            throw $Error("missing end group");
                        return message;
                    };

                    /**
                     * Decodes a RouteMeshAdmission message from the specified reader or buffer, length delimited.
                     * @function decodeDelimited
                     * @memberof zlink.experiment.service.v1.RouteMeshAdmission
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.RouteMeshAdmission & zlink.experiment.service.v1.RouteMeshAdmission.$Shape} RouteMeshAdmission
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    RouteMeshAdmission.decodeDelimited = function(reader) {
                        if (!(reader instanceof $Reader))
                            reader = new $Reader(reader);
                        return this.decode(reader, reader.size());
                    };

                    /**
                     * Verifies a RouteMeshAdmission message.
                     * @function verify
                     * @memberof zlink.experiment.service.v1.RouteMeshAdmission
                     * @static
                     * @param {Object.<string,*>} message Plain object to verify
                     * @returns {string|null} `null` if valid, otherwise the reason why it is not
                     */
                    RouteMeshAdmission.verify = function (message, _depth) {
                        if (typeof message !== "object" || message === null)
                            return "object expected";
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            return "max depth exceeded";
                        if (message.meshName != null && $Object.hasOwnProperty.call(message, "meshName"))
                            if (!$util.isString(message.meshName))
                                return "meshName: string expected";
                        if (message.securityIdentity != null && $Object.hasOwnProperty.call(message, "securityIdentity"))
                            if (!$util.isString(message.securityIdentity))
                                return "securityIdentity: string expected";
                        if (message.lifecycleGeneration != null && $Object.hasOwnProperty.call(message, "lifecycleGeneration"))
                            if (!$util.isInteger(message.lifecycleGeneration) && !(message.lifecycleGeneration && $util.isInteger(message.lifecycleGeneration.low) && $util.isInteger(message.lifecycleGeneration.high)))
                                return "lifecycleGeneration: integer|Long expected";
                        if (message.descriptorRevision != null && $Object.hasOwnProperty.call(message, "descriptorRevision"))
                            if (!$util.isInteger(message.descriptorRevision) && !(message.descriptorRevision && $util.isInteger(message.descriptorRevision.low) && $util.isInteger(message.descriptorRevision.high)))
                                return "descriptorRevision: integer|Long expected";
                        if (message.advertisedEndpoint != null && $Object.hasOwnProperty.call(message, "advertisedEndpoint"))
                            if (!$util.isString(message.advertisedEndpoint))
                                return "advertisedEndpoint: string expected";
                        if (message.channels != null && $Object.hasOwnProperty.call(message, "channels")) {
                            if (!$Array.isArray(message.channels))
                                return "channels: array expected";
                            for (var i = 0; i < message.channels.length; ++i) {
                                var error = $root.zlink.experiment.service.v1.ChannelEntry.verify(message.channels[i], _depth + 1);
                                if (error)
                                    return "channels." + error;
                            }
                        }
                        if (message.extension != null && $Object.hasOwnProperty.call(message, "extension")) {
                            var error = $root.zlink.experiment.service.v1.DescriptorExtension.verify(message.extension, _depth + 1);
                            if (error)
                                return "extension." + error;
                        }
                        return null;
                    };

                    /**
                     * Creates a RouteMeshAdmission message from a plain object. Also converts values to their respective internal types.
                     * @function fromObject
                     * @memberof zlink.experiment.service.v1.RouteMeshAdmission
                     * @static
                     * @param {Object.<string,*>} object Plain object
                     * @returns {zlink.experiment.service.v1.RouteMeshAdmission} RouteMeshAdmission
                     */
                    RouteMeshAdmission.fromObject = function (object, _depth) {
                        if (object instanceof $root.zlink.experiment.service.v1.RouteMeshAdmission)
                            return object;
                        if (!$util.isObject(object))
                            throw $TypeError(".zlink.experiment.service.v1.RouteMeshAdmission: object expected");
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var message = new $root.zlink.experiment.service.v1.RouteMeshAdmission();
                        if (object.meshName != null)
                            if (typeof object.meshName !== "string" || object.meshName.length)
                                message.meshName = $String(object.meshName);
                        if (object.securityIdentity != null)
                            if (typeof object.securityIdentity !== "string" || object.securityIdentity.length)
                                message.securityIdentity = $String(object.securityIdentity);
                        if (object.lifecycleGeneration != null)
                            if (typeof object.lifecycleGeneration === "object" ? object.lifecycleGeneration.low || object.lifecycleGeneration.high : $Number(object.lifecycleGeneration) !== 0)
                                if ($util.Long)
                                    message.lifecycleGeneration = $util.Long.fromValue(object.lifecycleGeneration, true);
                                else if (typeof object.lifecycleGeneration === "string")
                                    message.lifecycleGeneration = $parseInt(object.lifecycleGeneration, 10);
                                else if (typeof object.lifecycleGeneration === "number")
                                    message.lifecycleGeneration = object.lifecycleGeneration;
                                else if (typeof object.lifecycleGeneration === "object")
                                    message.lifecycleGeneration = new $util.LongBits(object.lifecycleGeneration.low >>> 0, object.lifecycleGeneration.high >>> 0).toNumber(true);
                        if (object.descriptorRevision != null)
                            if (typeof object.descriptorRevision === "object" ? object.descriptorRevision.low || object.descriptorRevision.high : $Number(object.descriptorRevision) !== 0)
                                if ($util.Long)
                                    message.descriptorRevision = $util.Long.fromValue(object.descriptorRevision, true);
                                else if (typeof object.descriptorRevision === "string")
                                    message.descriptorRevision = $parseInt(object.descriptorRevision, 10);
                                else if (typeof object.descriptorRevision === "number")
                                    message.descriptorRevision = object.descriptorRevision;
                                else if (typeof object.descriptorRevision === "object")
                                    message.descriptorRevision = new $util.LongBits(object.descriptorRevision.low >>> 0, object.descriptorRevision.high >>> 0).toNumber(true);
                        if (object.advertisedEndpoint != null)
                            if (typeof object.advertisedEndpoint !== "string" || object.advertisedEndpoint.length)
                                message.advertisedEndpoint = $String(object.advertisedEndpoint);
                        if (object.channels) {
                            if (!$Array.isArray(object.channels))
                                throw $TypeError(".zlink.experiment.service.v1.RouteMeshAdmission.channels: array expected");
                            message.channels = $Array(object.channels.length);
                            for (var i = 0; i < object.channels.length; ++i) {
                                if (!$util.isObject(object.channels[i]))
                                    throw $TypeError(".zlink.experiment.service.v1.RouteMeshAdmission.channels: object expected");
                                message.channels[i] = $root.zlink.experiment.service.v1.ChannelEntry.fromObject(object.channels[i], _depth + 1);
                            }
                        }
                        if (object.extension != null) {
                            if (!$util.isObject(object.extension))
                                throw $TypeError(".zlink.experiment.service.v1.RouteMeshAdmission.extension: object expected");
                            message.extension = $root.zlink.experiment.service.v1.DescriptorExtension.fromObject(object.extension, _depth + 1);
                        }
                        return message;
                    };

                    /**
                     * Creates a plain object from a RouteMeshAdmission message. Also converts values to other types if specified.
                     * @function toObject
                     * @memberof zlink.experiment.service.v1.RouteMeshAdmission
                     * @static
                     * @param {zlink.experiment.service.v1.RouteMeshAdmission} message RouteMeshAdmission
                     * @param {$protobuf.IConversionOptions} [options] Conversion options
                     * @returns {Object.<string,*>} Plain object
                     */
                    RouteMeshAdmission.toObject = function (message, options, _depth) {
                        if (!options)
                            options = {};
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var object = {};
                        if (options.arrays || options.defaults)
                            object.channels = [];
                        if (options.defaults) {
                            object.meshName = "";
                            object.securityIdentity = "";
                            if ($util.Long) {
                                var long = new $util.Long(0, 0, true);
                                object.lifecycleGeneration = options.longs === $String ? long.toString() : options.longs === $Number ? long.toNumber() : typeof $BigInt !== "undefined" && options.longs === $BigInt ? long.toBigInt() : long;
                            } else
                                object.lifecycleGeneration = options.longs === $String ? "0" : typeof $BigInt !== "undefined" && options.longs === $BigInt ? $BigInt("0") : 0;
                            if ($util.Long) {
                                var long = new $util.Long(0, 0, true);
                                object.descriptorRevision = options.longs === $String ? long.toString() : options.longs === $Number ? long.toNumber() : typeof $BigInt !== "undefined" && options.longs === $BigInt ? long.toBigInt() : long;
                            } else
                                object.descriptorRevision = options.longs === $String ? "0" : typeof $BigInt !== "undefined" && options.longs === $BigInt ? $BigInt("0") : 0;
                            object.advertisedEndpoint = "";
                            object.extension = null;
                        }
                        if (message.meshName != null && $Object.hasOwnProperty.call(message, "meshName"))
                            object.meshName = message.meshName;
                        if (message.securityIdentity != null && $Object.hasOwnProperty.call(message, "securityIdentity"))
                            object.securityIdentity = message.securityIdentity;
                        if (message.lifecycleGeneration != null && $Object.hasOwnProperty.call(message, "lifecycleGeneration"))
                            if (typeof $BigInt !== "undefined" && options.longs === $BigInt)
                                object.lifecycleGeneration = typeof message.lifecycleGeneration === "number" ? $BigInt(message.lifecycleGeneration) : $util.Long.fromBits(message.lifecycleGeneration.low >>> 0, message.lifecycleGeneration.high >>> 0, true).toBigInt();
                            else if (typeof message.lifecycleGeneration === "number")
                                object.lifecycleGeneration = options.longs === $String ? $String(message.lifecycleGeneration) : message.lifecycleGeneration;
                            else
                                object.lifecycleGeneration = options.longs === $String ? $util.Long.prototype.toString.call(message.lifecycleGeneration) : options.longs === $Number ? new $util.LongBits(message.lifecycleGeneration.low >>> 0, message.lifecycleGeneration.high >>> 0).toNumber(true) : message.lifecycleGeneration;
                        if (message.descriptorRevision != null && $Object.hasOwnProperty.call(message, "descriptorRevision"))
                            if (typeof $BigInt !== "undefined" && options.longs === $BigInt)
                                object.descriptorRevision = typeof message.descriptorRevision === "number" ? $BigInt(message.descriptorRevision) : $util.Long.fromBits(message.descriptorRevision.low >>> 0, message.descriptorRevision.high >>> 0, true).toBigInt();
                            else if (typeof message.descriptorRevision === "number")
                                object.descriptorRevision = options.longs === $String ? $String(message.descriptorRevision) : message.descriptorRevision;
                            else
                                object.descriptorRevision = options.longs === $String ? $util.Long.prototype.toString.call(message.descriptorRevision) : options.longs === $Number ? new $util.LongBits(message.descriptorRevision.low >>> 0, message.descriptorRevision.high >>> 0).toNumber(true) : message.descriptorRevision;
                        if (message.advertisedEndpoint != null && $Object.hasOwnProperty.call(message, "advertisedEndpoint"))
                            object.advertisedEndpoint = message.advertisedEndpoint;
                        if (message.channels && message.channels.length) {
                            object.channels = $Array(message.channels.length);
                            for (var j = 0; j < message.channels.length; ++j)
                                object.channels[j] = $root.zlink.experiment.service.v1.ChannelEntry.toObject(message.channels[j], options, _depth + 1);
                        }
                        if (message.extension != null && $Object.hasOwnProperty.call(message, "extension"))
                            object.extension = $root.zlink.experiment.service.v1.DescriptorExtension.toObject(message.extension, options, _depth + 1);
                        return object;
                    };

                    /**
                     * Converts this RouteMeshAdmission to JSON.
                     * @function toJSON
                     * @memberof zlink.experiment.service.v1.RouteMeshAdmission
                     * @instance
                     * @returns {Object.<string,*>} JSON object
                     */
                    RouteMeshAdmission.prototype.toJSON = function() {
                        return RouteMeshAdmission.toObject(this, $protobuf.util.toJSONOptions);
                    };

                    /**
                     * Gets the type url for RouteMeshAdmission
                     * @function getTypeUrl
                     * @memberof zlink.experiment.service.v1.RouteMeshAdmission
                     * @static
                     * @param {string} [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns {string} The type url
                     */
                    RouteMeshAdmission.getTypeUrl = function(prefix) {
                        if (prefix === $undefined)
                            prefix = "type.googleapis.com";
                        return prefix + "/zlink.experiment.service.v1.RouteMeshAdmission";
                    };

                    return RouteMeshAdmission;
                })();

                v1.ClientServerAdmission = (function() {

                    /**
                     * Properties of a ClientServerAdmission.
                     * @typedef {Object} zlink.experiment.service.v1.ClientServerAdmission.$Properties
                     * @property {zlink.experiment.service.v1.ClientAdmission.$Properties|null} [client] ClientServerAdmission client
                     * @property {zlink.experiment.service.v1.ServerAdmission.$Properties|null} [server] ClientServerAdmission server
                     * @property {"client"|"server"} [role] ClientServerAdmission role
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */

                    /**
                     * Properties of a ClientServerAdmission.
                     * @memberof zlink.experiment.service.v1
                     * @interface IClientServerAdmission
                     * @augments zlink.experiment.service.v1.ClientServerAdmission.$Properties
                     * @deprecated Use zlink.experiment.service.v1.ClientServerAdmission.$Properties instead.
                     */

                    /**
                     * Narrowed shape of a ClientServerAdmission.
                     * @typedef {{
                     *   client?: zlink.experiment.service.v1.ClientAdmission.$Shape|null;
                     *   server?: zlink.experiment.service.v1.ServerAdmission.$Shape|null;
                     *   $unknowns?: Array.<Uint8Array>;
                     * } & (
                     *   ({ role?: undefined; client?: null; server?: null }|{ role?: "client"; client: zlink.experiment.service.v1.ClientAdmission.$Shape; server?: null }|{ role?: "server"; client?: null; server: zlink.experiment.service.v1.ServerAdmission.$Shape })
                     * )} zlink.experiment.service.v1.ClientServerAdmission.$Shape
                     */

                    /**
                     * Constructs a new ClientServerAdmission.
                     * @memberof zlink.experiment.service.v1
                     * @classdesc Represents a ClientServerAdmission.
                     * @constructor
                     * @param {zlink.experiment.service.v1.ClientServerAdmission.$Properties=} [properties] Properties to set
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */
                    var ClientServerAdmission = function (properties) {
                        if (properties)
                            for (var keys = $Object.keys(properties), i = 0; i < keys.length; ++i)
                                if (properties[keys[i]] != null && keys[i] !== "__proto__")
                                    this[keys[i]] = properties[keys[i]];
                    };

                    /**
                     * ClientServerAdmission client.
                     * @member {zlink.experiment.service.v1.ClientAdmission.$Properties|null|undefined} client
                     * @memberof zlink.experiment.service.v1.ClientServerAdmission
                     * @instance
                     */
                    ClientServerAdmission.prototype.client = null;

                    /**
                     * ClientServerAdmission server.
                     * @member {zlink.experiment.service.v1.ServerAdmission.$Properties|null|undefined} server
                     * @memberof zlink.experiment.service.v1.ClientServerAdmission
                     * @instance
                     */
                    ClientServerAdmission.prototype.server = null;

                    // OneOf field names bound to virtual getters and setters
                    var $oneOfFields;

                    /**
                     * ClientServerAdmission role.
                     * @member {"client"|"server"|undefined} role
                     * @memberof zlink.experiment.service.v1.ClientServerAdmission
                     * @instance
                     */
                    $Object.defineProperty(ClientServerAdmission.prototype, "role", {
                        get: $util.oneOfGetter($oneOfFields = ["client", "server"]),
                        set: $util.oneOfSetter($oneOfFields)
                    });

                    /**
                     * Creates a new ClientServerAdmission instance using the specified properties.
                     * @function create
                     * @memberof zlink.experiment.service.v1.ClientServerAdmission
                     * @static
                     * @param {zlink.experiment.service.v1.ClientServerAdmission.$Properties=} [properties] Properties to set
                     * @returns {zlink.experiment.service.v1.ClientServerAdmission} ClientServerAdmission instance
                     * @type {{
                     *   (properties: zlink.experiment.service.v1.ClientServerAdmission.$Shape): zlink.experiment.service.v1.ClientServerAdmission & zlink.experiment.service.v1.ClientServerAdmission.$Shape;
                     *   (properties?: zlink.experiment.service.v1.ClientServerAdmission.$Properties): zlink.experiment.service.v1.ClientServerAdmission;
                     * }}
                     */
                    ClientServerAdmission.create = function(properties) {
                        return new ClientServerAdmission(properties);
                    };

                    /**
                     * Encodes the specified ClientServerAdmission message. Does not implicitly {@link zlink.experiment.service.v1.ClientServerAdmission.verify|verify} messages.
                     * @function encode
                     * @memberof zlink.experiment.service.v1.ClientServerAdmission
                     * @static
                     * @param {zlink.experiment.service.v1.ClientServerAdmission.$Properties} message ClientServerAdmission message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    ClientServerAdmission.encode = function (message, writer, _depth) {
                        if (!writer)
                            writer = $Writer.create();
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        if (message.client != null && $Object.hasOwnProperty.call(message, "client"))
                            $root.zlink.experiment.service.v1.ClientAdmission.encode(message.client, writer.uint32(/* id 1, wireType 2 =*/10).fork(), _depth + 1).ldelim();
                        if (message.server != null && $Object.hasOwnProperty.call(message, "server"))
                            $root.zlink.experiment.service.v1.ServerAdmission.encode(message.server, writer.uint32(/* id 2, wireType 2 =*/18).fork(), _depth + 1).ldelim();
                        if (message.$unknowns != null && $Object.hasOwnProperty.call(message, "$unknowns"))
                            for (var i = 0; i < message.$unknowns.length; ++i)
                                writer.raw(message.$unknowns[i]);
                        return writer;
                    };

                    /**
                     * Encodes the specified ClientServerAdmission message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.ClientServerAdmission.verify|verify} messages.
                     * @function encodeDelimited
                     * @memberof zlink.experiment.service.v1.ClientServerAdmission
                     * @static
                     * @param {zlink.experiment.service.v1.ClientServerAdmission.$Properties} message ClientServerAdmission message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    ClientServerAdmission.encodeDelimited = function(message, writer) {
                        return this.encode(message, (writer || $Writer.create()).fork()).ldelim();
                    };

                    /**
                     * Decodes a ClientServerAdmission message from the specified reader or buffer.
                     * @function decode
                     * @memberof zlink.experiment.service.v1.ClientServerAdmission
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @param {number} [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.ClientServerAdmission & zlink.experiment.service.v1.ClientServerAdmission.$Shape} ClientServerAdmission
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    ClientServerAdmission.decode = function (reader, length, _end, _depth, _target) {
                        if (!(reader instanceof $Reader))
                            reader = $Reader.create(reader);
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $Reader.recursionLimit)
                            throw $Error("max depth exceeded");
                        var end, message;
                        if (length === $undefined)
                            end = reader.len;
                        else {
                            end = reader.pos + length;
                            if (end > reader.len)
                                throw $RangeError("index out of range");
                            length = reader.len;
                            reader.len = end;
                        }
                        message = _target || new $root.zlink.experiment.service.v1.ClientServerAdmission();
                        while (reader.pos < end) {
                            var start = reader.pos;
                            var tag = reader.tag();
                            if (tag === _end) {
                                _end = $undefined;
                                break;
                            }
                            var wireType = tag & 7;
                            switch (tag >>>= 3) {
                            case 1: {
                                    if (wireType !== 2)
                                        break;
                                    message.client = $root.zlink.experiment.service.v1.ClientAdmission.decode(reader, reader.size(), $undefined, _depth + 1, message.client);
                                    message.role = "client";
                                    continue;
                                }
                            case 2: {
                                    if (wireType !== 2)
                                        break;
                                    message.server = $root.zlink.experiment.service.v1.ServerAdmission.decode(reader, reader.size(), $undefined, _depth + 1, message.server);
                                    message.role = "server";
                                    continue;
                                }
                            }
                            reader.skipType(wireType, _depth, tag);
                            if (!reader.discardUnknown) {
                                $util.makeProp(message, "$unknowns", false);
                                (message.$unknowns || (message.$unknowns = [])).push(reader.raw(start, reader.pos));
                            }
                        }
                        if (length !== $undefined) {
                            if (reader.pos !== end)
                                throw $RangeError("index out of range");
                            reader.len = length;
                        }
                        if (_end !== $undefined)
                            throw $Error("missing end group");
                        return message;
                    };

                    /**
                     * Decodes a ClientServerAdmission message from the specified reader or buffer, length delimited.
                     * @function decodeDelimited
                     * @memberof zlink.experiment.service.v1.ClientServerAdmission
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.ClientServerAdmission & zlink.experiment.service.v1.ClientServerAdmission.$Shape} ClientServerAdmission
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    ClientServerAdmission.decodeDelimited = function(reader) {
                        if (!(reader instanceof $Reader))
                            reader = new $Reader(reader);
                        return this.decode(reader, reader.size());
                    };

                    /**
                     * Verifies a ClientServerAdmission message.
                     * @function verify
                     * @memberof zlink.experiment.service.v1.ClientServerAdmission
                     * @static
                     * @param {Object.<string,*>} message Plain object to verify
                     * @returns {string|null} `null` if valid, otherwise the reason why it is not
                     */
                    ClientServerAdmission.verify = function (message, _depth) {
                        if (typeof message !== "object" || message === null)
                            return "object expected";
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            return "max depth exceeded";
                        var properties = {};
                        if (message.client != null && $Object.hasOwnProperty.call(message, "client")) {
                            properties.role = 1;
                            {
                                var error = $root.zlink.experiment.service.v1.ClientAdmission.verify(message.client, _depth + 1);
                                if (error)
                                    return "client." + error;
                            }
                        }
                        if (message.server != null && $Object.hasOwnProperty.call(message, "server")) {
                            if (properties.role === 1)
                                return "role: multiple values";
                            properties.role = 1;
                            {
                                var error = $root.zlink.experiment.service.v1.ServerAdmission.verify(message.server, _depth + 1);
                                if (error)
                                    return "server." + error;
                            }
                        }
                        return null;
                    };

                    /**
                     * Creates a ClientServerAdmission message from a plain object. Also converts values to their respective internal types.
                     * @function fromObject
                     * @memberof zlink.experiment.service.v1.ClientServerAdmission
                     * @static
                     * @param {Object.<string,*>} object Plain object
                     * @returns {zlink.experiment.service.v1.ClientServerAdmission} ClientServerAdmission
                     */
                    ClientServerAdmission.fromObject = function (object, _depth) {
                        if (object instanceof $root.zlink.experiment.service.v1.ClientServerAdmission)
                            return object;
                        if (!$util.isObject(object))
                            throw $TypeError(".zlink.experiment.service.v1.ClientServerAdmission: object expected");
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var message = new $root.zlink.experiment.service.v1.ClientServerAdmission();
                        if (object.client != null) {
                            if (!$util.isObject(object.client))
                                throw $TypeError(".zlink.experiment.service.v1.ClientServerAdmission.client: object expected");
                            message.client = $root.zlink.experiment.service.v1.ClientAdmission.fromObject(object.client, _depth + 1);
                        }
                        if (object.server != null) {
                            if (!$util.isObject(object.server))
                                throw $TypeError(".zlink.experiment.service.v1.ClientServerAdmission.server: object expected");
                            message.server = $root.zlink.experiment.service.v1.ServerAdmission.fromObject(object.server, _depth + 1);
                        }
                        return message;
                    };

                    /**
                     * Creates a plain object from a ClientServerAdmission message. Also converts values to other types if specified.
                     * @function toObject
                     * @memberof zlink.experiment.service.v1.ClientServerAdmission
                     * @static
                     * @param {zlink.experiment.service.v1.ClientServerAdmission} message ClientServerAdmission
                     * @param {$protobuf.IConversionOptions} [options] Conversion options
                     * @returns {Object.<string,*>} Plain object
                     */
                    ClientServerAdmission.toObject = function (message, options, _depth) {
                        if (!options)
                            options = {};
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var object = {};
                        if (message.client != null && $Object.hasOwnProperty.call(message, "client")) {
                            object.client = $root.zlink.experiment.service.v1.ClientAdmission.toObject(message.client, options, _depth + 1);
                            if (options.oneofs)
                                object.role = "client";
                        }
                        if (message.server != null && $Object.hasOwnProperty.call(message, "server")) {
                            object.server = $root.zlink.experiment.service.v1.ServerAdmission.toObject(message.server, options, _depth + 1);
                            if (options.oneofs)
                                object.role = "server";
                        }
                        return object;
                    };

                    /**
                     * Converts this ClientServerAdmission to JSON.
                     * @function toJSON
                     * @memberof zlink.experiment.service.v1.ClientServerAdmission
                     * @instance
                     * @returns {Object.<string,*>} JSON object
                     */
                    ClientServerAdmission.prototype.toJSON = function() {
                        return ClientServerAdmission.toObject(this, $protobuf.util.toJSONOptions);
                    };

                    /**
                     * Gets the type url for ClientServerAdmission
                     * @function getTypeUrl
                     * @memberof zlink.experiment.service.v1.ClientServerAdmission
                     * @static
                     * @param {string} [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns {string} The type url
                     */
                    ClientServerAdmission.getTypeUrl = function(prefix) {
                        if (prefix === $undefined)
                            prefix = "type.googleapis.com";
                        return prefix + "/zlink.experiment.service.v1.ClientServerAdmission";
                    };

                    return ClientServerAdmission;
                })();

                v1.ClientAdmission = (function() {

                    /**
                     * Properties of a ClientAdmission.
                     * @typedef {Object} zlink.experiment.service.v1.ClientAdmission.$Properties
                     * @property {string|null} [channelName] ClientAdmission channelName
                     * @property {string|null} [securityIdentity] ClientAdmission securityIdentity
                     * @property {number|null} [normalizedEffectiveMaxMessageBytes] ClientAdmission normalizedEffectiveMaxMessageBytes
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */

                    /**
                     * Properties of a ClientAdmission.
                     * @memberof zlink.experiment.service.v1
                     * @interface IClientAdmission
                     * @augments zlink.experiment.service.v1.ClientAdmission.$Properties
                     * @deprecated Use zlink.experiment.service.v1.ClientAdmission.$Properties instead.
                     */

                    /**
                     * Shape of a ClientAdmission.
                     * @typedef {zlink.experiment.service.v1.ClientAdmission.$Properties} zlink.experiment.service.v1.ClientAdmission.$Shape
                     */

                    /**
                     * Constructs a new ClientAdmission.
                     * @memberof zlink.experiment.service.v1
                     * @classdesc Represents a ClientAdmission.
                     * @constructor
                     * @param {zlink.experiment.service.v1.ClientAdmission.$Properties=} [properties] Properties to set
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */
                    var ClientAdmission = function (properties) {
                        if (properties)
                            for (var keys = $Object.keys(properties), i = 0; i < keys.length; ++i)
                                if (properties[keys[i]] != null && keys[i] !== "__proto__")
                                    this[keys[i]] = properties[keys[i]];
                    };

                    /**
                     * ClientAdmission channelName.
                     * @member {string} channelName
                     * @memberof zlink.experiment.service.v1.ClientAdmission
                     * @instance
                     */
                    ClientAdmission.prototype.channelName = "";

                    /**
                     * ClientAdmission securityIdentity.
                     * @member {string} securityIdentity
                     * @memberof zlink.experiment.service.v1.ClientAdmission
                     * @instance
                     */
                    ClientAdmission.prototype.securityIdentity = "";

                    /**
                     * ClientAdmission normalizedEffectiveMaxMessageBytes.
                     * @member {number} normalizedEffectiveMaxMessageBytes
                     * @memberof zlink.experiment.service.v1.ClientAdmission
                     * @instance
                     */
                    ClientAdmission.prototype.normalizedEffectiveMaxMessageBytes = 0;

                    /**
                     * Creates a new ClientAdmission instance using the specified properties.
                     * @function create
                     * @memberof zlink.experiment.service.v1.ClientAdmission
                     * @static
                     * @param {zlink.experiment.service.v1.ClientAdmission.$Properties=} [properties] Properties to set
                     * @returns {zlink.experiment.service.v1.ClientAdmission} ClientAdmission instance
                     * @type {{
                     *   (properties: zlink.experiment.service.v1.ClientAdmission.$Shape): zlink.experiment.service.v1.ClientAdmission & zlink.experiment.service.v1.ClientAdmission.$Shape;
                     *   (properties?: zlink.experiment.service.v1.ClientAdmission.$Properties): zlink.experiment.service.v1.ClientAdmission;
                     * }}
                     */
                    ClientAdmission.create = function(properties) {
                        return new ClientAdmission(properties);
                    };

                    /**
                     * Encodes the specified ClientAdmission message. Does not implicitly {@link zlink.experiment.service.v1.ClientAdmission.verify|verify} messages.
                     * @function encode
                     * @memberof zlink.experiment.service.v1.ClientAdmission
                     * @static
                     * @param {zlink.experiment.service.v1.ClientAdmission.$Properties} message ClientAdmission message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    ClientAdmission.encode = function (message, writer, _depth) {
                        if (!writer)
                            writer = $Writer.create();
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        if (message.channelName != null && $Object.hasOwnProperty.call(message, "channelName") && message.channelName !== "")
                            writer.uint32(/* id 1, wireType 2 =*/10).string(message.channelName);
                        if (message.securityIdentity != null && $Object.hasOwnProperty.call(message, "securityIdentity") && message.securityIdentity !== "")
                            writer.uint32(/* id 2, wireType 2 =*/18).string(message.securityIdentity);
                        if (message.normalizedEffectiveMaxMessageBytes != null && $Object.hasOwnProperty.call(message, "normalizedEffectiveMaxMessageBytes") && message.normalizedEffectiveMaxMessageBytes !== 0)
                            writer.uint32(/* id 3, wireType 0 =*/24).uint32(message.normalizedEffectiveMaxMessageBytes);
                        if (message.$unknowns != null && $Object.hasOwnProperty.call(message, "$unknowns"))
                            for (var i = 0; i < message.$unknowns.length; ++i)
                                writer.raw(message.$unknowns[i]);
                        return writer;
                    };

                    /**
                     * Encodes the specified ClientAdmission message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.ClientAdmission.verify|verify} messages.
                     * @function encodeDelimited
                     * @memberof zlink.experiment.service.v1.ClientAdmission
                     * @static
                     * @param {zlink.experiment.service.v1.ClientAdmission.$Properties} message ClientAdmission message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    ClientAdmission.encodeDelimited = function(message, writer) {
                        return this.encode(message, (writer || $Writer.create()).fork()).ldelim();
                    };

                    /**
                     * Decodes a ClientAdmission message from the specified reader or buffer.
                     * @function decode
                     * @memberof zlink.experiment.service.v1.ClientAdmission
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @param {number} [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.ClientAdmission & zlink.experiment.service.v1.ClientAdmission.$Shape} ClientAdmission
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    ClientAdmission.decode = function (reader, length, _end, _depth, _target) {
                        if (!(reader instanceof $Reader))
                            reader = $Reader.create(reader);
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $Reader.recursionLimit)
                            throw $Error("max depth exceeded");
                        var end, message, value;
                        if (length === $undefined)
                            end = reader.len;
                        else {
                            end = reader.pos + length;
                            if (end > reader.len)
                                throw $RangeError("index out of range");
                            length = reader.len;
                            reader.len = end;
                        }
                        message = _target || new $root.zlink.experiment.service.v1.ClientAdmission();
                        while (reader.pos < end) {
                            var start = reader.pos;
                            var tag = reader.tag();
                            if (tag === _end) {
                                _end = $undefined;
                                break;
                            }
                            var wireType = tag & 7;
                            switch (tag >>>= 3) {
                            case 1: {
                                    if (wireType !== 2)
                                        break;
                                    if ((value = reader.stringVerify()).length)
                                        message.channelName = value;
                                    else
                                        delete message.channelName;
                                    continue;
                                }
                            case 2: {
                                    if (wireType !== 2)
                                        break;
                                    if ((value = reader.stringVerify()).length)
                                        message.securityIdentity = value;
                                    else
                                        delete message.securityIdentity;
                                    continue;
                                }
                            case 3: {
                                    if (wireType !== 0)
                                        break;
                                    if (value = reader.uint32())
                                        message.normalizedEffectiveMaxMessageBytes = value;
                                    else
                                        delete message.normalizedEffectiveMaxMessageBytes;
                                    continue;
                                }
                            }
                            reader.skipType(wireType, _depth, tag);
                            if (!reader.discardUnknown) {
                                $util.makeProp(message, "$unknowns", false);
                                (message.$unknowns || (message.$unknowns = [])).push(reader.raw(start, reader.pos));
                            }
                        }
                        if (length !== $undefined) {
                            if (reader.pos !== end)
                                throw $RangeError("index out of range");
                            reader.len = length;
                        }
                        if (_end !== $undefined)
                            throw $Error("missing end group");
                        return message;
                    };

                    /**
                     * Decodes a ClientAdmission message from the specified reader or buffer, length delimited.
                     * @function decodeDelimited
                     * @memberof zlink.experiment.service.v1.ClientAdmission
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.ClientAdmission & zlink.experiment.service.v1.ClientAdmission.$Shape} ClientAdmission
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    ClientAdmission.decodeDelimited = function(reader) {
                        if (!(reader instanceof $Reader))
                            reader = new $Reader(reader);
                        return this.decode(reader, reader.size());
                    };

                    /**
                     * Verifies a ClientAdmission message.
                     * @function verify
                     * @memberof zlink.experiment.service.v1.ClientAdmission
                     * @static
                     * @param {Object.<string,*>} message Plain object to verify
                     * @returns {string|null} `null` if valid, otherwise the reason why it is not
                     */
                    ClientAdmission.verify = function (message, _depth) {
                        if (typeof message !== "object" || message === null)
                            return "object expected";
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            return "max depth exceeded";
                        if (message.channelName != null && $Object.hasOwnProperty.call(message, "channelName"))
                            if (!$util.isString(message.channelName))
                                return "channelName: string expected";
                        if (message.securityIdentity != null && $Object.hasOwnProperty.call(message, "securityIdentity"))
                            if (!$util.isString(message.securityIdentity))
                                return "securityIdentity: string expected";
                        if (message.normalizedEffectiveMaxMessageBytes != null && $Object.hasOwnProperty.call(message, "normalizedEffectiveMaxMessageBytes"))
                            if (!$util.isInteger(message.normalizedEffectiveMaxMessageBytes))
                                return "normalizedEffectiveMaxMessageBytes: integer expected";
                        return null;
                    };

                    /**
                     * Creates a ClientAdmission message from a plain object. Also converts values to their respective internal types.
                     * @function fromObject
                     * @memberof zlink.experiment.service.v1.ClientAdmission
                     * @static
                     * @param {Object.<string,*>} object Plain object
                     * @returns {zlink.experiment.service.v1.ClientAdmission} ClientAdmission
                     */
                    ClientAdmission.fromObject = function (object, _depth) {
                        if (object instanceof $root.zlink.experiment.service.v1.ClientAdmission)
                            return object;
                        if (!$util.isObject(object))
                            throw $TypeError(".zlink.experiment.service.v1.ClientAdmission: object expected");
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var message = new $root.zlink.experiment.service.v1.ClientAdmission();
                        if (object.channelName != null)
                            if (typeof object.channelName !== "string" || object.channelName.length)
                                message.channelName = $String(object.channelName);
                        if (object.securityIdentity != null)
                            if (typeof object.securityIdentity !== "string" || object.securityIdentity.length)
                                message.securityIdentity = $String(object.securityIdentity);
                        if (object.normalizedEffectiveMaxMessageBytes != null)
                            if ($Number(object.normalizedEffectiveMaxMessageBytes) !== 0)
                                message.normalizedEffectiveMaxMessageBytes = object.normalizedEffectiveMaxMessageBytes >>> 0;
                        return message;
                    };

                    /**
                     * Creates a plain object from a ClientAdmission message. Also converts values to other types if specified.
                     * @function toObject
                     * @memberof zlink.experiment.service.v1.ClientAdmission
                     * @static
                     * @param {zlink.experiment.service.v1.ClientAdmission} message ClientAdmission
                     * @param {$protobuf.IConversionOptions} [options] Conversion options
                     * @returns {Object.<string,*>} Plain object
                     */
                    ClientAdmission.toObject = function (message, options, _depth) {
                        if (!options)
                            options = {};
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var object = {};
                        if (options.defaults) {
                            object.channelName = "";
                            object.securityIdentity = "";
                            object.normalizedEffectiveMaxMessageBytes = 0;
                        }
                        if (message.channelName != null && $Object.hasOwnProperty.call(message, "channelName"))
                            object.channelName = message.channelName;
                        if (message.securityIdentity != null && $Object.hasOwnProperty.call(message, "securityIdentity"))
                            object.securityIdentity = message.securityIdentity;
                        if (message.normalizedEffectiveMaxMessageBytes != null && $Object.hasOwnProperty.call(message, "normalizedEffectiveMaxMessageBytes"))
                            object.normalizedEffectiveMaxMessageBytes = message.normalizedEffectiveMaxMessageBytes;
                        return object;
                    };

                    /**
                     * Converts this ClientAdmission to JSON.
                     * @function toJSON
                     * @memberof zlink.experiment.service.v1.ClientAdmission
                     * @instance
                     * @returns {Object.<string,*>} JSON object
                     */
                    ClientAdmission.prototype.toJSON = function() {
                        return ClientAdmission.toObject(this, $protobuf.util.toJSONOptions);
                    };

                    /**
                     * Gets the type url for ClientAdmission
                     * @function getTypeUrl
                     * @memberof zlink.experiment.service.v1.ClientAdmission
                     * @static
                     * @param {string} [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns {string} The type url
                     */
                    ClientAdmission.getTypeUrl = function(prefix) {
                        if (prefix === $undefined)
                            prefix = "type.googleapis.com";
                        return prefix + "/zlink.experiment.service.v1.ClientAdmission";
                    };

                    return ClientAdmission;
                })();

                v1.ServerAdmission = (function() {

                    /**
                     * Properties of a ServerAdmission.
                     * @typedef {Object} zlink.experiment.service.v1.ServerAdmission.$Properties
                     * @property {string|null} [channelName] ServerAdmission channelName
                     * @property {Uint8Array|null} [serverRid] ServerAdmission serverRid
                     * @property {number|Long|null} [lifecycleGeneration] ServerAdmission lifecycleGeneration
                     * @property {number|Long|null} [descriptorRevision] ServerAdmission descriptorRevision
                     * @property {number|null} [weight] ServerAdmission weight
                     * @property {number|null} [runtimeState] ServerAdmission runtimeState
                     * @property {string|null} [securityIdentity] ServerAdmission securityIdentity
                     * @property {number|null} [normalizedEffectiveMaxMessageBytes] ServerAdmission normalizedEffectiveMaxMessageBytes
                     * @property {string|null} [advertisedEndpoint] ServerAdmission advertisedEndpoint
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */

                    /**
                     * Properties of a ServerAdmission.
                     * @memberof zlink.experiment.service.v1
                     * @interface IServerAdmission
                     * @augments zlink.experiment.service.v1.ServerAdmission.$Properties
                     * @deprecated Use zlink.experiment.service.v1.ServerAdmission.$Properties instead.
                     */

                    /**
                     * Shape of a ServerAdmission.
                     * @typedef {zlink.experiment.service.v1.ServerAdmission.$Properties} zlink.experiment.service.v1.ServerAdmission.$Shape
                     */

                    /**
                     * Constructs a new ServerAdmission.
                     * @memberof zlink.experiment.service.v1
                     * @classdesc Represents a ServerAdmission.
                     * @constructor
                     * @param {zlink.experiment.service.v1.ServerAdmission.$Properties=} [properties] Properties to set
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */
                    var ServerAdmission = function (properties) {
                        if (properties)
                            for (var keys = $Object.keys(properties), i = 0; i < keys.length; ++i)
                                if (properties[keys[i]] != null && keys[i] !== "__proto__")
                                    this[keys[i]] = properties[keys[i]];
                    };

                    /**
                     * ServerAdmission channelName.
                     * @member {string} channelName
                     * @memberof zlink.experiment.service.v1.ServerAdmission
                     * @instance
                     */
                    ServerAdmission.prototype.channelName = "";

                    /**
                     * ServerAdmission serverRid.
                     * @member {Uint8Array} serverRid
                     * @memberof zlink.experiment.service.v1.ServerAdmission
                     * @instance
                     */
                    ServerAdmission.prototype.serverRid = $util.newBuffer([]);

                    /**
                     * ServerAdmission lifecycleGeneration.
                     * @member {number|Long} lifecycleGeneration
                     * @memberof zlink.experiment.service.v1.ServerAdmission
                     * @instance
                     */
                    ServerAdmission.prototype.lifecycleGeneration = $util.Long ? $util.Long.fromBits(0,0,true) : 0;

                    /**
                     * ServerAdmission descriptorRevision.
                     * @member {number|Long} descriptorRevision
                     * @memberof zlink.experiment.service.v1.ServerAdmission
                     * @instance
                     */
                    ServerAdmission.prototype.descriptorRevision = $util.Long ? $util.Long.fromBits(0,0,true) : 0;

                    /**
                     * ServerAdmission weight.
                     * @member {number} weight
                     * @memberof zlink.experiment.service.v1.ServerAdmission
                     * @instance
                     */
                    ServerAdmission.prototype.weight = 0;

                    /**
                     * ServerAdmission runtimeState.
                     * @member {number} runtimeState
                     * @memberof zlink.experiment.service.v1.ServerAdmission
                     * @instance
                     */
                    ServerAdmission.prototype.runtimeState = 0;

                    /**
                     * ServerAdmission securityIdentity.
                     * @member {string} securityIdentity
                     * @memberof zlink.experiment.service.v1.ServerAdmission
                     * @instance
                     */
                    ServerAdmission.prototype.securityIdentity = "";

                    /**
                     * ServerAdmission normalizedEffectiveMaxMessageBytes.
                     * @member {number} normalizedEffectiveMaxMessageBytes
                     * @memberof zlink.experiment.service.v1.ServerAdmission
                     * @instance
                     */
                    ServerAdmission.prototype.normalizedEffectiveMaxMessageBytes = 0;

                    /**
                     * ServerAdmission advertisedEndpoint.
                     * @member {string} advertisedEndpoint
                     * @memberof zlink.experiment.service.v1.ServerAdmission
                     * @instance
                     */
                    ServerAdmission.prototype.advertisedEndpoint = "";

                    /**
                     * Creates a new ServerAdmission instance using the specified properties.
                     * @function create
                     * @memberof zlink.experiment.service.v1.ServerAdmission
                     * @static
                     * @param {zlink.experiment.service.v1.ServerAdmission.$Properties=} [properties] Properties to set
                     * @returns {zlink.experiment.service.v1.ServerAdmission} ServerAdmission instance
                     * @type {{
                     *   (properties: zlink.experiment.service.v1.ServerAdmission.$Shape): zlink.experiment.service.v1.ServerAdmission & zlink.experiment.service.v1.ServerAdmission.$Shape;
                     *   (properties?: zlink.experiment.service.v1.ServerAdmission.$Properties): zlink.experiment.service.v1.ServerAdmission;
                     * }}
                     */
                    ServerAdmission.create = function(properties) {
                        return new ServerAdmission(properties);
                    };

                    /**
                     * Encodes the specified ServerAdmission message. Does not implicitly {@link zlink.experiment.service.v1.ServerAdmission.verify|verify} messages.
                     * @function encode
                     * @memberof zlink.experiment.service.v1.ServerAdmission
                     * @static
                     * @param {zlink.experiment.service.v1.ServerAdmission.$Properties} message ServerAdmission message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    ServerAdmission.encode = function (message, writer, _depth) {
                        if (!writer)
                            writer = $Writer.create();
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        if (message.channelName != null && $Object.hasOwnProperty.call(message, "channelName") && message.channelName !== "")
                            writer.uint32(/* id 1, wireType 2 =*/10).string(message.channelName);
                        if (message.serverRid != null && $Object.hasOwnProperty.call(message, "serverRid") && message.serverRid.length)
                            writer.uint32(/* id 2, wireType 2 =*/18).bytes(message.serverRid);
                        if (message.lifecycleGeneration != null && $Object.hasOwnProperty.call(message, "lifecycleGeneration") && (typeof message.lifecycleGeneration === "object" ? message.lifecycleGeneration.low || message.lifecycleGeneration.high : message.lifecycleGeneration !== 0))
                            writer.uint32(/* id 3, wireType 1 =*/25).fixed64(message.lifecycleGeneration);
                        if (message.descriptorRevision != null && $Object.hasOwnProperty.call(message, "descriptorRevision") && (typeof message.descriptorRevision === "object" ? message.descriptorRevision.low || message.descriptorRevision.high : message.descriptorRevision !== 0))
                            writer.uint32(/* id 4, wireType 1 =*/33).fixed64(message.descriptorRevision);
                        if (message.weight != null && $Object.hasOwnProperty.call(message, "weight") && message.weight !== 0)
                            writer.uint32(/* id 5, wireType 0 =*/40).uint32(message.weight);
                        if (message.runtimeState != null && $Object.hasOwnProperty.call(message, "runtimeState") && message.runtimeState !== 0)
                            writer.uint32(/* id 6, wireType 0 =*/48).uint32(message.runtimeState);
                        if (message.securityIdentity != null && $Object.hasOwnProperty.call(message, "securityIdentity") && message.securityIdentity !== "")
                            writer.uint32(/* id 7, wireType 2 =*/58).string(message.securityIdentity);
                        if (message.normalizedEffectiveMaxMessageBytes != null && $Object.hasOwnProperty.call(message, "normalizedEffectiveMaxMessageBytes") && message.normalizedEffectiveMaxMessageBytes !== 0)
                            writer.uint32(/* id 8, wireType 0 =*/64).uint32(message.normalizedEffectiveMaxMessageBytes);
                        if (message.advertisedEndpoint != null && $Object.hasOwnProperty.call(message, "advertisedEndpoint") && message.advertisedEndpoint !== "")
                            writer.uint32(/* id 9, wireType 2 =*/74).string(message.advertisedEndpoint);
                        if (message.$unknowns != null && $Object.hasOwnProperty.call(message, "$unknowns"))
                            for (var i = 0; i < message.$unknowns.length; ++i)
                                writer.raw(message.$unknowns[i]);
                        return writer;
                    };

                    /**
                     * Encodes the specified ServerAdmission message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.ServerAdmission.verify|verify} messages.
                     * @function encodeDelimited
                     * @memberof zlink.experiment.service.v1.ServerAdmission
                     * @static
                     * @param {zlink.experiment.service.v1.ServerAdmission.$Properties} message ServerAdmission message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    ServerAdmission.encodeDelimited = function(message, writer) {
                        return this.encode(message, (writer || $Writer.create()).fork()).ldelim();
                    };

                    /**
                     * Decodes a ServerAdmission message from the specified reader or buffer.
                     * @function decode
                     * @memberof zlink.experiment.service.v1.ServerAdmission
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @param {number} [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.ServerAdmission & zlink.experiment.service.v1.ServerAdmission.$Shape} ServerAdmission
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    ServerAdmission.decode = function (reader, length, _end, _depth, _target) {
                        if (!(reader instanceof $Reader))
                            reader = $Reader.create(reader);
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $Reader.recursionLimit)
                            throw $Error("max depth exceeded");
                        var end, message, value;
                        if (length === $undefined)
                            end = reader.len;
                        else {
                            end = reader.pos + length;
                            if (end > reader.len)
                                throw $RangeError("index out of range");
                            length = reader.len;
                            reader.len = end;
                        }
                        message = _target || new $root.zlink.experiment.service.v1.ServerAdmission();
                        while (reader.pos < end) {
                            var start = reader.pos;
                            var tag = reader.tag();
                            if (tag === _end) {
                                _end = $undefined;
                                break;
                            }
                            var wireType = tag & 7;
                            switch (tag >>>= 3) {
                            case 1: {
                                    if (wireType !== 2)
                                        break;
                                    if ((value = reader.stringVerify()).length)
                                        message.channelName = value;
                                    else
                                        delete message.channelName;
                                    continue;
                                }
                            case 2: {
                                    if (wireType !== 2)
                                        break;
                                    if ((value = reader.bytes()).length)
                                        message.serverRid = value;
                                    else
                                        delete message.serverRid;
                                    continue;
                                }
                            case 3: {
                                    if (wireType !== 1)
                                        break;
                                    if (typeof (value = reader.fixed64()) === "object" ? value.low || value.high : value !== 0)
                                        message.lifecycleGeneration = value;
                                    else
                                        delete message.lifecycleGeneration;
                                    continue;
                                }
                            case 4: {
                                    if (wireType !== 1)
                                        break;
                                    if (typeof (value = reader.fixed64()) === "object" ? value.low || value.high : value !== 0)
                                        message.descriptorRevision = value;
                                    else
                                        delete message.descriptorRevision;
                                    continue;
                                }
                            case 5: {
                                    if (wireType !== 0)
                                        break;
                                    if (value = reader.uint32())
                                        message.weight = value;
                                    else
                                        delete message.weight;
                                    continue;
                                }
                            case 6: {
                                    if (wireType !== 0)
                                        break;
                                    if (value = reader.uint32())
                                        message.runtimeState = value;
                                    else
                                        delete message.runtimeState;
                                    continue;
                                }
                            case 7: {
                                    if (wireType !== 2)
                                        break;
                                    if ((value = reader.stringVerify()).length)
                                        message.securityIdentity = value;
                                    else
                                        delete message.securityIdentity;
                                    continue;
                                }
                            case 8: {
                                    if (wireType !== 0)
                                        break;
                                    if (value = reader.uint32())
                                        message.normalizedEffectiveMaxMessageBytes = value;
                                    else
                                        delete message.normalizedEffectiveMaxMessageBytes;
                                    continue;
                                }
                            case 9: {
                                    if (wireType !== 2)
                                        break;
                                    if ((value = reader.stringVerify()).length)
                                        message.advertisedEndpoint = value;
                                    else
                                        delete message.advertisedEndpoint;
                                    continue;
                                }
                            }
                            reader.skipType(wireType, _depth, tag);
                            if (!reader.discardUnknown) {
                                $util.makeProp(message, "$unknowns", false);
                                (message.$unknowns || (message.$unknowns = [])).push(reader.raw(start, reader.pos));
                            }
                        }
                        if (length !== $undefined) {
                            if (reader.pos !== end)
                                throw $RangeError("index out of range");
                            reader.len = length;
                        }
                        if (_end !== $undefined)
                            throw $Error("missing end group");
                        return message;
                    };

                    /**
                     * Decodes a ServerAdmission message from the specified reader or buffer, length delimited.
                     * @function decodeDelimited
                     * @memberof zlink.experiment.service.v1.ServerAdmission
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.ServerAdmission & zlink.experiment.service.v1.ServerAdmission.$Shape} ServerAdmission
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    ServerAdmission.decodeDelimited = function(reader) {
                        if (!(reader instanceof $Reader))
                            reader = new $Reader(reader);
                        return this.decode(reader, reader.size());
                    };

                    /**
                     * Verifies a ServerAdmission message.
                     * @function verify
                     * @memberof zlink.experiment.service.v1.ServerAdmission
                     * @static
                     * @param {Object.<string,*>} message Plain object to verify
                     * @returns {string|null} `null` if valid, otherwise the reason why it is not
                     */
                    ServerAdmission.verify = function (message, _depth) {
                        if (typeof message !== "object" || message === null)
                            return "object expected";
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            return "max depth exceeded";
                        if (message.channelName != null && $Object.hasOwnProperty.call(message, "channelName"))
                            if (!$util.isString(message.channelName))
                                return "channelName: string expected";
                        if (message.serverRid != null && $Object.hasOwnProperty.call(message, "serverRid"))
                            if (!(message.serverRid && typeof message.serverRid.length === "number" || $util.isString(message.serverRid)))
                                return "serverRid: buffer expected";
                        if (message.lifecycleGeneration != null && $Object.hasOwnProperty.call(message, "lifecycleGeneration"))
                            if (!$util.isInteger(message.lifecycleGeneration) && !(message.lifecycleGeneration && $util.isInteger(message.lifecycleGeneration.low) && $util.isInteger(message.lifecycleGeneration.high)))
                                return "lifecycleGeneration: integer|Long expected";
                        if (message.descriptorRevision != null && $Object.hasOwnProperty.call(message, "descriptorRevision"))
                            if (!$util.isInteger(message.descriptorRevision) && !(message.descriptorRevision && $util.isInteger(message.descriptorRevision.low) && $util.isInteger(message.descriptorRevision.high)))
                                return "descriptorRevision: integer|Long expected";
                        if (message.weight != null && $Object.hasOwnProperty.call(message, "weight"))
                            if (!$util.isInteger(message.weight))
                                return "weight: integer expected";
                        if (message.runtimeState != null && $Object.hasOwnProperty.call(message, "runtimeState"))
                            if (!$util.isInteger(message.runtimeState))
                                return "runtimeState: integer expected";
                        if (message.securityIdentity != null && $Object.hasOwnProperty.call(message, "securityIdentity"))
                            if (!$util.isString(message.securityIdentity))
                                return "securityIdentity: string expected";
                        if (message.normalizedEffectiveMaxMessageBytes != null && $Object.hasOwnProperty.call(message, "normalizedEffectiveMaxMessageBytes"))
                            if (!$util.isInteger(message.normalizedEffectiveMaxMessageBytes))
                                return "normalizedEffectiveMaxMessageBytes: integer expected";
                        if (message.advertisedEndpoint != null && $Object.hasOwnProperty.call(message, "advertisedEndpoint"))
                            if (!$util.isString(message.advertisedEndpoint))
                                return "advertisedEndpoint: string expected";
                        return null;
                    };

                    /**
                     * Creates a ServerAdmission message from a plain object. Also converts values to their respective internal types.
                     * @function fromObject
                     * @memberof zlink.experiment.service.v1.ServerAdmission
                     * @static
                     * @param {Object.<string,*>} object Plain object
                     * @returns {zlink.experiment.service.v1.ServerAdmission} ServerAdmission
                     */
                    ServerAdmission.fromObject = function (object, _depth) {
                        if (object instanceof $root.zlink.experiment.service.v1.ServerAdmission)
                            return object;
                        if (!$util.isObject(object))
                            throw $TypeError(".zlink.experiment.service.v1.ServerAdmission: object expected");
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var message = new $root.zlink.experiment.service.v1.ServerAdmission();
                        if (object.channelName != null)
                            if (typeof object.channelName !== "string" || object.channelName.length)
                                message.channelName = $String(object.channelName);
                        if (object.serverRid != null)
                            if (object.serverRid.length)
                                if (typeof object.serverRid === "string")
                                    $util.base64.decode(object.serverRid, message.serverRid = $util.newBuffer($util.base64.length(object.serverRid)), 0);
                                else if (object.serverRid.length >= 0)
                                    message.serverRid = object.serverRid;
                        if (object.lifecycleGeneration != null)
                            if (typeof object.lifecycleGeneration === "object" ? object.lifecycleGeneration.low || object.lifecycleGeneration.high : $Number(object.lifecycleGeneration) !== 0)
                                if ($util.Long)
                                    message.lifecycleGeneration = $util.Long.fromValue(object.lifecycleGeneration, true);
                                else if (typeof object.lifecycleGeneration === "string")
                                    message.lifecycleGeneration = $parseInt(object.lifecycleGeneration, 10);
                                else if (typeof object.lifecycleGeneration === "number")
                                    message.lifecycleGeneration = object.lifecycleGeneration;
                                else if (typeof object.lifecycleGeneration === "object")
                                    message.lifecycleGeneration = new $util.LongBits(object.lifecycleGeneration.low >>> 0, object.lifecycleGeneration.high >>> 0).toNumber(true);
                        if (object.descriptorRevision != null)
                            if (typeof object.descriptorRevision === "object" ? object.descriptorRevision.low || object.descriptorRevision.high : $Number(object.descriptorRevision) !== 0)
                                if ($util.Long)
                                    message.descriptorRevision = $util.Long.fromValue(object.descriptorRevision, true);
                                else if (typeof object.descriptorRevision === "string")
                                    message.descriptorRevision = $parseInt(object.descriptorRevision, 10);
                                else if (typeof object.descriptorRevision === "number")
                                    message.descriptorRevision = object.descriptorRevision;
                                else if (typeof object.descriptorRevision === "object")
                                    message.descriptorRevision = new $util.LongBits(object.descriptorRevision.low >>> 0, object.descriptorRevision.high >>> 0).toNumber(true);
                        if (object.weight != null)
                            if ($Number(object.weight) !== 0)
                                message.weight = object.weight >>> 0;
                        if (object.runtimeState != null)
                            if ($Number(object.runtimeState) !== 0)
                                message.runtimeState = object.runtimeState >>> 0;
                        if (object.securityIdentity != null)
                            if (typeof object.securityIdentity !== "string" || object.securityIdentity.length)
                                message.securityIdentity = $String(object.securityIdentity);
                        if (object.normalizedEffectiveMaxMessageBytes != null)
                            if ($Number(object.normalizedEffectiveMaxMessageBytes) !== 0)
                                message.normalizedEffectiveMaxMessageBytes = object.normalizedEffectiveMaxMessageBytes >>> 0;
                        if (object.advertisedEndpoint != null)
                            if (typeof object.advertisedEndpoint !== "string" || object.advertisedEndpoint.length)
                                message.advertisedEndpoint = $String(object.advertisedEndpoint);
                        return message;
                    };

                    /**
                     * Creates a plain object from a ServerAdmission message. Also converts values to other types if specified.
                     * @function toObject
                     * @memberof zlink.experiment.service.v1.ServerAdmission
                     * @static
                     * @param {zlink.experiment.service.v1.ServerAdmission} message ServerAdmission
                     * @param {$protobuf.IConversionOptions} [options] Conversion options
                     * @returns {Object.<string,*>} Plain object
                     */
                    ServerAdmission.toObject = function (message, options, _depth) {
                        if (!options)
                            options = {};
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var object = {};
                        if (options.defaults) {
                            object.channelName = "";
                            if (options.bytes === $String)
                                object.serverRid = "";
                            else {
                                object.serverRid = [];
                                if (options.bytes !== $Array)
                                    object.serverRid = $util.newBuffer(object.serverRid);
                            }
                            if ($util.Long) {
                                var long = new $util.Long(0, 0, true);
                                object.lifecycleGeneration = options.longs === $String ? long.toString() : options.longs === $Number ? long.toNumber() : typeof $BigInt !== "undefined" && options.longs === $BigInt ? long.toBigInt() : long;
                            } else
                                object.lifecycleGeneration = options.longs === $String ? "0" : typeof $BigInt !== "undefined" && options.longs === $BigInt ? $BigInt("0") : 0;
                            if ($util.Long) {
                                var long = new $util.Long(0, 0, true);
                                object.descriptorRevision = options.longs === $String ? long.toString() : options.longs === $Number ? long.toNumber() : typeof $BigInt !== "undefined" && options.longs === $BigInt ? long.toBigInt() : long;
                            } else
                                object.descriptorRevision = options.longs === $String ? "0" : typeof $BigInt !== "undefined" && options.longs === $BigInt ? $BigInt("0") : 0;
                            object.weight = 0;
                            object.runtimeState = 0;
                            object.securityIdentity = "";
                            object.normalizedEffectiveMaxMessageBytes = 0;
                            object.advertisedEndpoint = "";
                        }
                        if (message.channelName != null && $Object.hasOwnProperty.call(message, "channelName"))
                            object.channelName = message.channelName;
                        if (message.serverRid != null && $Object.hasOwnProperty.call(message, "serverRid"))
                            object.serverRid = options.bytes === $String ? $util.base64.encode(message.serverRid, 0, message.serverRid.length) : options.bytes === $Array ? $Array.prototype.slice.call(message.serverRid) : message.serverRid;
                        if (message.lifecycleGeneration != null && $Object.hasOwnProperty.call(message, "lifecycleGeneration"))
                            if (typeof $BigInt !== "undefined" && options.longs === $BigInt)
                                object.lifecycleGeneration = typeof message.lifecycleGeneration === "number" ? $BigInt(message.lifecycleGeneration) : $util.Long.fromBits(message.lifecycleGeneration.low >>> 0, message.lifecycleGeneration.high >>> 0, true).toBigInt();
                            else if (typeof message.lifecycleGeneration === "number")
                                object.lifecycleGeneration = options.longs === $String ? $String(message.lifecycleGeneration) : message.lifecycleGeneration;
                            else
                                object.lifecycleGeneration = options.longs === $String ? $util.Long.prototype.toString.call(message.lifecycleGeneration) : options.longs === $Number ? new $util.LongBits(message.lifecycleGeneration.low >>> 0, message.lifecycleGeneration.high >>> 0).toNumber(true) : message.lifecycleGeneration;
                        if (message.descriptorRevision != null && $Object.hasOwnProperty.call(message, "descriptorRevision"))
                            if (typeof $BigInt !== "undefined" && options.longs === $BigInt)
                                object.descriptorRevision = typeof message.descriptorRevision === "number" ? $BigInt(message.descriptorRevision) : $util.Long.fromBits(message.descriptorRevision.low >>> 0, message.descriptorRevision.high >>> 0, true).toBigInt();
                            else if (typeof message.descriptorRevision === "number")
                                object.descriptorRevision = options.longs === $String ? $String(message.descriptorRevision) : message.descriptorRevision;
                            else
                                object.descriptorRevision = options.longs === $String ? $util.Long.prototype.toString.call(message.descriptorRevision) : options.longs === $Number ? new $util.LongBits(message.descriptorRevision.low >>> 0, message.descriptorRevision.high >>> 0).toNumber(true) : message.descriptorRevision;
                        if (message.weight != null && $Object.hasOwnProperty.call(message, "weight"))
                            object.weight = message.weight;
                        if (message.runtimeState != null && $Object.hasOwnProperty.call(message, "runtimeState"))
                            object.runtimeState = message.runtimeState;
                        if (message.securityIdentity != null && $Object.hasOwnProperty.call(message, "securityIdentity"))
                            object.securityIdentity = message.securityIdentity;
                        if (message.normalizedEffectiveMaxMessageBytes != null && $Object.hasOwnProperty.call(message, "normalizedEffectiveMaxMessageBytes"))
                            object.normalizedEffectiveMaxMessageBytes = message.normalizedEffectiveMaxMessageBytes;
                        if (message.advertisedEndpoint != null && $Object.hasOwnProperty.call(message, "advertisedEndpoint"))
                            object.advertisedEndpoint = message.advertisedEndpoint;
                        return object;
                    };

                    /**
                     * Converts this ServerAdmission to JSON.
                     * @function toJSON
                     * @memberof zlink.experiment.service.v1.ServerAdmission
                     * @instance
                     * @returns {Object.<string,*>} JSON object
                     */
                    ServerAdmission.prototype.toJSON = function() {
                        return ServerAdmission.toObject(this, $protobuf.util.toJSONOptions);
                    };

                    /**
                     * Gets the type url for ServerAdmission
                     * @function getTypeUrl
                     * @memberof zlink.experiment.service.v1.ServerAdmission
                     * @static
                     * @param {string} [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns {string} The type url
                     */
                    ServerAdmission.getTypeUrl = function(prefix) {
                        if (prefix === $undefined)
                            prefix = "type.googleapis.com";
                        return prefix + "/zlink.experiment.service.v1.ServerAdmission";
                    };

                    return ServerAdmission;
                })();

                v1.ChannelEntry = (function() {

                    /**
                     * Properties of a ChannelEntry.
                     * @typedef {Object} zlink.experiment.service.v1.ChannelEntry.$Properties
                     * @property {string|null} [channelName] ChannelEntry channelName
                     * @property {number|null} [weight] ChannelEntry weight
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */

                    /**
                     * Properties of a ChannelEntry.
                     * @memberof zlink.experiment.service.v1
                     * @interface IChannelEntry
                     * @augments zlink.experiment.service.v1.ChannelEntry.$Properties
                     * @deprecated Use zlink.experiment.service.v1.ChannelEntry.$Properties instead.
                     */

                    /**
                     * Shape of a ChannelEntry.
                     * @typedef {zlink.experiment.service.v1.ChannelEntry.$Properties} zlink.experiment.service.v1.ChannelEntry.$Shape
                     */

                    /**
                     * Constructs a new ChannelEntry.
                     * @memberof zlink.experiment.service.v1
                     * @classdesc Represents a ChannelEntry.
                     * @constructor
                     * @param {zlink.experiment.service.v1.ChannelEntry.$Properties=} [properties] Properties to set
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */
                    var ChannelEntry = function (properties) {
                        if (properties)
                            for (var keys = $Object.keys(properties), i = 0; i < keys.length; ++i)
                                if (properties[keys[i]] != null && keys[i] !== "__proto__")
                                    this[keys[i]] = properties[keys[i]];
                    };

                    /**
                     * ChannelEntry channelName.
                     * @member {string} channelName
                     * @memberof zlink.experiment.service.v1.ChannelEntry
                     * @instance
                     */
                    ChannelEntry.prototype.channelName = "";

                    /**
                     * ChannelEntry weight.
                     * @member {number} weight
                     * @memberof zlink.experiment.service.v1.ChannelEntry
                     * @instance
                     */
                    ChannelEntry.prototype.weight = 0;

                    /**
                     * Creates a new ChannelEntry instance using the specified properties.
                     * @function create
                     * @memberof zlink.experiment.service.v1.ChannelEntry
                     * @static
                     * @param {zlink.experiment.service.v1.ChannelEntry.$Properties=} [properties] Properties to set
                     * @returns {zlink.experiment.service.v1.ChannelEntry} ChannelEntry instance
                     * @type {{
                     *   (properties: zlink.experiment.service.v1.ChannelEntry.$Shape): zlink.experiment.service.v1.ChannelEntry & zlink.experiment.service.v1.ChannelEntry.$Shape;
                     *   (properties?: zlink.experiment.service.v1.ChannelEntry.$Properties): zlink.experiment.service.v1.ChannelEntry;
                     * }}
                     */
                    ChannelEntry.create = function(properties) {
                        return new ChannelEntry(properties);
                    };

                    /**
                     * Encodes the specified ChannelEntry message. Does not implicitly {@link zlink.experiment.service.v1.ChannelEntry.verify|verify} messages.
                     * @function encode
                     * @memberof zlink.experiment.service.v1.ChannelEntry
                     * @static
                     * @param {zlink.experiment.service.v1.ChannelEntry.$Properties} message ChannelEntry message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    ChannelEntry.encode = function (message, writer, _depth) {
                        if (!writer)
                            writer = $Writer.create();
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        if (message.channelName != null && $Object.hasOwnProperty.call(message, "channelName") && message.channelName !== "")
                            writer.uint32(/* id 1, wireType 2 =*/10).string(message.channelName);
                        if (message.weight != null && $Object.hasOwnProperty.call(message, "weight") && message.weight !== 0)
                            writer.uint32(/* id 2, wireType 0 =*/16).uint32(message.weight);
                        if (message.$unknowns != null && $Object.hasOwnProperty.call(message, "$unknowns"))
                            for (var i = 0; i < message.$unknowns.length; ++i)
                                writer.raw(message.$unknowns[i]);
                        return writer;
                    };

                    /**
                     * Encodes the specified ChannelEntry message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.ChannelEntry.verify|verify} messages.
                     * @function encodeDelimited
                     * @memberof zlink.experiment.service.v1.ChannelEntry
                     * @static
                     * @param {zlink.experiment.service.v1.ChannelEntry.$Properties} message ChannelEntry message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    ChannelEntry.encodeDelimited = function(message, writer) {
                        return this.encode(message, (writer || $Writer.create()).fork()).ldelim();
                    };

                    /**
                     * Decodes a ChannelEntry message from the specified reader or buffer.
                     * @function decode
                     * @memberof zlink.experiment.service.v1.ChannelEntry
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @param {number} [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.ChannelEntry & zlink.experiment.service.v1.ChannelEntry.$Shape} ChannelEntry
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    ChannelEntry.decode = function (reader, length, _end, _depth, _target) {
                        if (!(reader instanceof $Reader))
                            reader = $Reader.create(reader);
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $Reader.recursionLimit)
                            throw $Error("max depth exceeded");
                        var end, message, value;
                        if (length === $undefined)
                            end = reader.len;
                        else {
                            end = reader.pos + length;
                            if (end > reader.len)
                                throw $RangeError("index out of range");
                            length = reader.len;
                            reader.len = end;
                        }
                        message = _target || new $root.zlink.experiment.service.v1.ChannelEntry();
                        while (reader.pos < end) {
                            var start = reader.pos;
                            var tag = reader.tag();
                            if (tag === _end) {
                                _end = $undefined;
                                break;
                            }
                            var wireType = tag & 7;
                            switch (tag >>>= 3) {
                            case 1: {
                                    if (wireType !== 2)
                                        break;
                                    if ((value = reader.stringVerify()).length)
                                        message.channelName = value;
                                    else
                                        delete message.channelName;
                                    continue;
                                }
                            case 2: {
                                    if (wireType !== 0)
                                        break;
                                    if (value = reader.uint32())
                                        message.weight = value;
                                    else
                                        delete message.weight;
                                    continue;
                                }
                            }
                            reader.skipType(wireType, _depth, tag);
                            if (!reader.discardUnknown) {
                                $util.makeProp(message, "$unknowns", false);
                                (message.$unknowns || (message.$unknowns = [])).push(reader.raw(start, reader.pos));
                            }
                        }
                        if (length !== $undefined) {
                            if (reader.pos !== end)
                                throw $RangeError("index out of range");
                            reader.len = length;
                        }
                        if (_end !== $undefined)
                            throw $Error("missing end group");
                        return message;
                    };

                    /**
                     * Decodes a ChannelEntry message from the specified reader or buffer, length delimited.
                     * @function decodeDelimited
                     * @memberof zlink.experiment.service.v1.ChannelEntry
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.ChannelEntry & zlink.experiment.service.v1.ChannelEntry.$Shape} ChannelEntry
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    ChannelEntry.decodeDelimited = function(reader) {
                        if (!(reader instanceof $Reader))
                            reader = new $Reader(reader);
                        return this.decode(reader, reader.size());
                    };

                    /**
                     * Verifies a ChannelEntry message.
                     * @function verify
                     * @memberof zlink.experiment.service.v1.ChannelEntry
                     * @static
                     * @param {Object.<string,*>} message Plain object to verify
                     * @returns {string|null} `null` if valid, otherwise the reason why it is not
                     */
                    ChannelEntry.verify = function (message, _depth) {
                        if (typeof message !== "object" || message === null)
                            return "object expected";
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            return "max depth exceeded";
                        if (message.channelName != null && $Object.hasOwnProperty.call(message, "channelName"))
                            if (!$util.isString(message.channelName))
                                return "channelName: string expected";
                        if (message.weight != null && $Object.hasOwnProperty.call(message, "weight"))
                            if (!$util.isInteger(message.weight))
                                return "weight: integer expected";
                        return null;
                    };

                    /**
                     * Creates a ChannelEntry message from a plain object. Also converts values to their respective internal types.
                     * @function fromObject
                     * @memberof zlink.experiment.service.v1.ChannelEntry
                     * @static
                     * @param {Object.<string,*>} object Plain object
                     * @returns {zlink.experiment.service.v1.ChannelEntry} ChannelEntry
                     */
                    ChannelEntry.fromObject = function (object, _depth) {
                        if (object instanceof $root.zlink.experiment.service.v1.ChannelEntry)
                            return object;
                        if (!$util.isObject(object))
                            throw $TypeError(".zlink.experiment.service.v1.ChannelEntry: object expected");
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var message = new $root.zlink.experiment.service.v1.ChannelEntry();
                        if (object.channelName != null)
                            if (typeof object.channelName !== "string" || object.channelName.length)
                                message.channelName = $String(object.channelName);
                        if (object.weight != null)
                            if ($Number(object.weight) !== 0)
                                message.weight = object.weight >>> 0;
                        return message;
                    };

                    /**
                     * Creates a plain object from a ChannelEntry message. Also converts values to other types if specified.
                     * @function toObject
                     * @memberof zlink.experiment.service.v1.ChannelEntry
                     * @static
                     * @param {zlink.experiment.service.v1.ChannelEntry} message ChannelEntry
                     * @param {$protobuf.IConversionOptions} [options] Conversion options
                     * @returns {Object.<string,*>} Plain object
                     */
                    ChannelEntry.toObject = function (message, options, _depth) {
                        if (!options)
                            options = {};
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var object = {};
                        if (options.defaults) {
                            object.channelName = "";
                            object.weight = 0;
                        }
                        if (message.channelName != null && $Object.hasOwnProperty.call(message, "channelName"))
                            object.channelName = message.channelName;
                        if (message.weight != null && $Object.hasOwnProperty.call(message, "weight"))
                            object.weight = message.weight;
                        return object;
                    };

                    /**
                     * Converts this ChannelEntry to JSON.
                     * @function toJSON
                     * @memberof zlink.experiment.service.v1.ChannelEntry
                     * @instance
                     * @returns {Object.<string,*>} JSON object
                     */
                    ChannelEntry.prototype.toJSON = function() {
                        return ChannelEntry.toObject(this, $protobuf.util.toJSONOptions);
                    };

                    /**
                     * Gets the type url for ChannelEntry
                     * @function getTypeUrl
                     * @memberof zlink.experiment.service.v1.ChannelEntry
                     * @static
                     * @param {string} [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns {string} The type url
                     */
                    ChannelEntry.getTypeUrl = function(prefix) {
                        if (prefix === $undefined)
                            prefix = "type.googleapis.com";
                        return prefix + "/zlink.experiment.service.v1.ChannelEntry";
                    };

                    return ChannelEntry;
                })();

                v1.TextList = (function() {

                    /**
                     * Properties of a TextList.
                     * @typedef {Object} zlink.experiment.service.v1.TextList.$Properties
                     * @property {Array.<string>|null} [values] TextList values
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */

                    /**
                     * Properties of a TextList.
                     * @memberof zlink.experiment.service.v1
                     * @interface ITextList
                     * @augments zlink.experiment.service.v1.TextList.$Properties
                     * @deprecated Use zlink.experiment.service.v1.TextList.$Properties instead.
                     */

                    /**
                     * Shape of a TextList.
                     * @typedef {zlink.experiment.service.v1.TextList.$Properties} zlink.experiment.service.v1.TextList.$Shape
                     */

                    /**
                     * Constructs a new TextList.
                     * @memberof zlink.experiment.service.v1
                     * @classdesc Represents a TextList.
                     * @constructor
                     * @param {zlink.experiment.service.v1.TextList.$Properties=} [properties] Properties to set
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */
                    var TextList = function (properties) {
                        this.values = [];
                        if (properties)
                            for (var keys = $Object.keys(properties), i = 0; i < keys.length; ++i)
                                if (properties[keys[i]] != null && keys[i] !== "__proto__")
                                    this[keys[i]] = properties[keys[i]];
                    };

                    /**
                     * TextList values.
                     * @member {Array.<string>} values
                     * @memberof zlink.experiment.service.v1.TextList
                     * @instance
                     */
                    TextList.prototype.values = $util.emptyArray;

                    /**
                     * Creates a new TextList instance using the specified properties.
                     * @function create
                     * @memberof zlink.experiment.service.v1.TextList
                     * @static
                     * @param {zlink.experiment.service.v1.TextList.$Properties=} [properties] Properties to set
                     * @returns {zlink.experiment.service.v1.TextList} TextList instance
                     * @type {{
                     *   (properties: zlink.experiment.service.v1.TextList.$Shape): zlink.experiment.service.v1.TextList & zlink.experiment.service.v1.TextList.$Shape;
                     *   (properties?: zlink.experiment.service.v1.TextList.$Properties): zlink.experiment.service.v1.TextList;
                     * }}
                     */
                    TextList.create = function(properties) {
                        return new TextList(properties);
                    };

                    /**
                     * Encodes the specified TextList message. Does not implicitly {@link zlink.experiment.service.v1.TextList.verify|verify} messages.
                     * @function encode
                     * @memberof zlink.experiment.service.v1.TextList
                     * @static
                     * @param {zlink.experiment.service.v1.TextList.$Properties} message TextList message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    TextList.encode = function (message, writer, _depth) {
                        if (!writer)
                            writer = $Writer.create();
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        if (message.values != null && message.values.length)
                            for (var i = 0; i < message.values.length; ++i)
                                writer.uint32(/* id 1, wireType 2 =*/10).string(message.values[i]);
                        if (message.$unknowns != null && $Object.hasOwnProperty.call(message, "$unknowns"))
                            for (var i = 0; i < message.$unknowns.length; ++i)
                                writer.raw(message.$unknowns[i]);
                        return writer;
                    };

                    /**
                     * Encodes the specified TextList message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.TextList.verify|verify} messages.
                     * @function encodeDelimited
                     * @memberof zlink.experiment.service.v1.TextList
                     * @static
                     * @param {zlink.experiment.service.v1.TextList.$Properties} message TextList message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    TextList.encodeDelimited = function(message, writer) {
                        return this.encode(message, (writer || $Writer.create()).fork()).ldelim();
                    };

                    /**
                     * Decodes a TextList message from the specified reader or buffer.
                     * @function decode
                     * @memberof zlink.experiment.service.v1.TextList
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @param {number} [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.TextList & zlink.experiment.service.v1.TextList.$Shape} TextList
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    TextList.decode = function (reader, length, _end, _depth, _target) {
                        if (!(reader instanceof $Reader))
                            reader = $Reader.create(reader);
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $Reader.recursionLimit)
                            throw $Error("max depth exceeded");
                        var end, message;
                        if (length === $undefined)
                            end = reader.len;
                        else {
                            end = reader.pos + length;
                            if (end > reader.len)
                                throw $RangeError("index out of range");
                            length = reader.len;
                            reader.len = end;
                        }
                        message = _target || new $root.zlink.experiment.service.v1.TextList();
                        while (reader.pos < end) {
                            var start = reader.pos;
                            var tag = reader.tag();
                            if (tag === _end) {
                                _end = $undefined;
                                break;
                            }
                            var wireType = tag & 7;
                            switch (tag >>>= 3) {
                            case 1: {
                                    if (wireType !== 2)
                                        break;
                                    if (!(message.values && message.values.length))
                                        message.values = [];
                                    message.values.push(reader.stringVerify());
                                    continue;
                                }
                            }
                            reader.skipType(wireType, _depth, tag);
                            if (!reader.discardUnknown) {
                                $util.makeProp(message, "$unknowns", false);
                                (message.$unknowns || (message.$unknowns = [])).push(reader.raw(start, reader.pos));
                            }
                        }
                        if (length !== $undefined) {
                            if (reader.pos !== end)
                                throw $RangeError("index out of range");
                            reader.len = length;
                        }
                        if (_end !== $undefined)
                            throw $Error("missing end group");
                        return message;
                    };

                    /**
                     * Decodes a TextList message from the specified reader or buffer, length delimited.
                     * @function decodeDelimited
                     * @memberof zlink.experiment.service.v1.TextList
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.TextList & zlink.experiment.service.v1.TextList.$Shape} TextList
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    TextList.decodeDelimited = function(reader) {
                        if (!(reader instanceof $Reader))
                            reader = new $Reader(reader);
                        return this.decode(reader, reader.size());
                    };

                    /**
                     * Verifies a TextList message.
                     * @function verify
                     * @memberof zlink.experiment.service.v1.TextList
                     * @static
                     * @param {Object.<string,*>} message Plain object to verify
                     * @returns {string|null} `null` if valid, otherwise the reason why it is not
                     */
                    TextList.verify = function (message, _depth) {
                        if (typeof message !== "object" || message === null)
                            return "object expected";
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            return "max depth exceeded";
                        if (message.values != null && $Object.hasOwnProperty.call(message, "values")) {
                            if (!$Array.isArray(message.values))
                                return "values: array expected";
                            for (var i = 0; i < message.values.length; ++i)
                                if (!$util.isString(message.values[i]))
                                    return "values: string[] expected";
                        }
                        return null;
                    };

                    /**
                     * Creates a TextList message from a plain object. Also converts values to their respective internal types.
                     * @function fromObject
                     * @memberof zlink.experiment.service.v1.TextList
                     * @static
                     * @param {Object.<string,*>} object Plain object
                     * @returns {zlink.experiment.service.v1.TextList} TextList
                     */
                    TextList.fromObject = function (object, _depth) {
                        if (object instanceof $root.zlink.experiment.service.v1.TextList)
                            return object;
                        if (!$util.isObject(object))
                            throw $TypeError(".zlink.experiment.service.v1.TextList: object expected");
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var message = new $root.zlink.experiment.service.v1.TextList();
                        if (object.values) {
                            if (!$Array.isArray(object.values))
                                throw $TypeError(".zlink.experiment.service.v1.TextList.values: array expected");
                            message.values = $Array(object.values.length);
                            for (var i = 0; i < object.values.length; ++i)
                                message.values[i] = $String(object.values[i]);
                        }
                        return message;
                    };

                    /**
                     * Creates a plain object from a TextList message. Also converts values to other types if specified.
                     * @function toObject
                     * @memberof zlink.experiment.service.v1.TextList
                     * @static
                     * @param {zlink.experiment.service.v1.TextList} message TextList
                     * @param {$protobuf.IConversionOptions} [options] Conversion options
                     * @returns {Object.<string,*>} Plain object
                     */
                    TextList.toObject = function (message, options, _depth) {
                        if (!options)
                            options = {};
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var object = {};
                        if (options.arrays || options.defaults)
                            object.values = [];
                        if (message.values && message.values.length) {
                            object.values = $Array(message.values.length);
                            for (var j = 0; j < message.values.length; ++j)
                                object.values[j] = message.values[j];
                        }
                        return object;
                    };

                    /**
                     * Converts this TextList to JSON.
                     * @function toJSON
                     * @memberof zlink.experiment.service.v1.TextList
                     * @instance
                     * @returns {Object.<string,*>} JSON object
                     */
                    TextList.prototype.toJSON = function() {
                        return TextList.toObject(this, $protobuf.util.toJSONOptions);
                    };

                    /**
                     * Gets the type url for TextList
                     * @function getTypeUrl
                     * @memberof zlink.experiment.service.v1.TextList
                     * @static
                     * @param {string} [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns {string} The type url
                     */
                    TextList.getTypeUrl = function(prefix) {
                        if (prefix === $undefined)
                            prefix = "type.googleapis.com";
                        return prefix + "/zlink.experiment.service.v1.TextList";
                    };

                    return TextList;
                })();

                v1.StatefulCapabilityList = (function() {

                    /**
                     * Properties of a StatefulCapabilityList.
                     * @typedef {Object} zlink.experiment.service.v1.StatefulCapabilityList.$Properties
                     * @property {Array.<zlink.experiment.service.v1.StatefulCapability.$Properties>|null} [values] StatefulCapabilityList values
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */

                    /**
                     * Properties of a StatefulCapabilityList.
                     * @memberof zlink.experiment.service.v1
                     * @interface IStatefulCapabilityList
                     * @augments zlink.experiment.service.v1.StatefulCapabilityList.$Properties
                     * @deprecated Use zlink.experiment.service.v1.StatefulCapabilityList.$Properties instead.
                     */

                    /**
                     * Shape of a StatefulCapabilityList.
                     * @typedef {zlink.experiment.service.v1.StatefulCapabilityList.$Properties} zlink.experiment.service.v1.StatefulCapabilityList.$Shape
                     */

                    /**
                     * Constructs a new StatefulCapabilityList.
                     * @memberof zlink.experiment.service.v1
                     * @classdesc Represents a StatefulCapabilityList.
                     * @constructor
                     * @param {zlink.experiment.service.v1.StatefulCapabilityList.$Properties=} [properties] Properties to set
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */
                    var StatefulCapabilityList = function (properties) {
                        this.values = [];
                        if (properties)
                            for (var keys = $Object.keys(properties), i = 0; i < keys.length; ++i)
                                if (properties[keys[i]] != null && keys[i] !== "__proto__")
                                    this[keys[i]] = properties[keys[i]];
                    };

                    /**
                     * StatefulCapabilityList values.
                     * @member {Array.<zlink.experiment.service.v1.StatefulCapability.$Properties>} values
                     * @memberof zlink.experiment.service.v1.StatefulCapabilityList
                     * @instance
                     */
                    StatefulCapabilityList.prototype.values = $util.emptyArray;

                    /**
                     * Creates a new StatefulCapabilityList instance using the specified properties.
                     * @function create
                     * @memberof zlink.experiment.service.v1.StatefulCapabilityList
                     * @static
                     * @param {zlink.experiment.service.v1.StatefulCapabilityList.$Properties=} [properties] Properties to set
                     * @returns {zlink.experiment.service.v1.StatefulCapabilityList} StatefulCapabilityList instance
                     * @type {{
                     *   (properties: zlink.experiment.service.v1.StatefulCapabilityList.$Shape): zlink.experiment.service.v1.StatefulCapabilityList & zlink.experiment.service.v1.StatefulCapabilityList.$Shape;
                     *   (properties?: zlink.experiment.service.v1.StatefulCapabilityList.$Properties): zlink.experiment.service.v1.StatefulCapabilityList;
                     * }}
                     */
                    StatefulCapabilityList.create = function(properties) {
                        return new StatefulCapabilityList(properties);
                    };

                    /**
                     * Encodes the specified StatefulCapabilityList message. Does not implicitly {@link zlink.experiment.service.v1.StatefulCapabilityList.verify|verify} messages.
                     * @function encode
                     * @memberof zlink.experiment.service.v1.StatefulCapabilityList
                     * @static
                     * @param {zlink.experiment.service.v1.StatefulCapabilityList.$Properties} message StatefulCapabilityList message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    StatefulCapabilityList.encode = function (message, writer, _depth) {
                        if (!writer)
                            writer = $Writer.create();
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        if (message.values != null && message.values.length)
                            for (var i = 0; i < message.values.length; ++i)
                                $root.zlink.experiment.service.v1.StatefulCapability.encode(message.values[i], writer.uint32(/* id 1, wireType 2 =*/10).fork(), _depth + 1).ldelim();
                        if (message.$unknowns != null && $Object.hasOwnProperty.call(message, "$unknowns"))
                            for (var i = 0; i < message.$unknowns.length; ++i)
                                writer.raw(message.$unknowns[i]);
                        return writer;
                    };

                    /**
                     * Encodes the specified StatefulCapabilityList message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.StatefulCapabilityList.verify|verify} messages.
                     * @function encodeDelimited
                     * @memberof zlink.experiment.service.v1.StatefulCapabilityList
                     * @static
                     * @param {zlink.experiment.service.v1.StatefulCapabilityList.$Properties} message StatefulCapabilityList message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    StatefulCapabilityList.encodeDelimited = function(message, writer) {
                        return this.encode(message, (writer || $Writer.create()).fork()).ldelim();
                    };

                    /**
                     * Decodes a StatefulCapabilityList message from the specified reader or buffer.
                     * @function decode
                     * @memberof zlink.experiment.service.v1.StatefulCapabilityList
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @param {number} [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.StatefulCapabilityList & zlink.experiment.service.v1.StatefulCapabilityList.$Shape} StatefulCapabilityList
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    StatefulCapabilityList.decode = function (reader, length, _end, _depth, _target) {
                        if (!(reader instanceof $Reader))
                            reader = $Reader.create(reader);
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $Reader.recursionLimit)
                            throw $Error("max depth exceeded");
                        var end, message;
                        if (length === $undefined)
                            end = reader.len;
                        else {
                            end = reader.pos + length;
                            if (end > reader.len)
                                throw $RangeError("index out of range");
                            length = reader.len;
                            reader.len = end;
                        }
                        message = _target || new $root.zlink.experiment.service.v1.StatefulCapabilityList();
                        while (reader.pos < end) {
                            var start = reader.pos;
                            var tag = reader.tag();
                            if (tag === _end) {
                                _end = $undefined;
                                break;
                            }
                            var wireType = tag & 7;
                            switch (tag >>>= 3) {
                            case 1: {
                                    if (wireType !== 2)
                                        break;
                                    if (!(message.values && message.values.length))
                                        message.values = [];
                                    message.values.push($root.zlink.experiment.service.v1.StatefulCapability.decode(reader, reader.size(), $undefined, _depth + 1));
                                    continue;
                                }
                            }
                            reader.skipType(wireType, _depth, tag);
                            if (!reader.discardUnknown) {
                                $util.makeProp(message, "$unknowns", false);
                                (message.$unknowns || (message.$unknowns = [])).push(reader.raw(start, reader.pos));
                            }
                        }
                        if (length !== $undefined) {
                            if (reader.pos !== end)
                                throw $RangeError("index out of range");
                            reader.len = length;
                        }
                        if (_end !== $undefined)
                            throw $Error("missing end group");
                        return message;
                    };

                    /**
                     * Decodes a StatefulCapabilityList message from the specified reader or buffer, length delimited.
                     * @function decodeDelimited
                     * @memberof zlink.experiment.service.v1.StatefulCapabilityList
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.StatefulCapabilityList & zlink.experiment.service.v1.StatefulCapabilityList.$Shape} StatefulCapabilityList
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    StatefulCapabilityList.decodeDelimited = function(reader) {
                        if (!(reader instanceof $Reader))
                            reader = new $Reader(reader);
                        return this.decode(reader, reader.size());
                    };

                    /**
                     * Verifies a StatefulCapabilityList message.
                     * @function verify
                     * @memberof zlink.experiment.service.v1.StatefulCapabilityList
                     * @static
                     * @param {Object.<string,*>} message Plain object to verify
                     * @returns {string|null} `null` if valid, otherwise the reason why it is not
                     */
                    StatefulCapabilityList.verify = function (message, _depth) {
                        if (typeof message !== "object" || message === null)
                            return "object expected";
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            return "max depth exceeded";
                        if (message.values != null && $Object.hasOwnProperty.call(message, "values")) {
                            if (!$Array.isArray(message.values))
                                return "values: array expected";
                            for (var i = 0; i < message.values.length; ++i) {
                                var error = $root.zlink.experiment.service.v1.StatefulCapability.verify(message.values[i], _depth + 1);
                                if (error)
                                    return "values." + error;
                            }
                        }
                        return null;
                    };

                    /**
                     * Creates a StatefulCapabilityList message from a plain object. Also converts values to their respective internal types.
                     * @function fromObject
                     * @memberof zlink.experiment.service.v1.StatefulCapabilityList
                     * @static
                     * @param {Object.<string,*>} object Plain object
                     * @returns {zlink.experiment.service.v1.StatefulCapabilityList} StatefulCapabilityList
                     */
                    StatefulCapabilityList.fromObject = function (object, _depth) {
                        if (object instanceof $root.zlink.experiment.service.v1.StatefulCapabilityList)
                            return object;
                        if (!$util.isObject(object))
                            throw $TypeError(".zlink.experiment.service.v1.StatefulCapabilityList: object expected");
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var message = new $root.zlink.experiment.service.v1.StatefulCapabilityList();
                        if (object.values) {
                            if (!$Array.isArray(object.values))
                                throw $TypeError(".zlink.experiment.service.v1.StatefulCapabilityList.values: array expected");
                            message.values = $Array(object.values.length);
                            for (var i = 0; i < object.values.length; ++i) {
                                if (!$util.isObject(object.values[i]))
                                    throw $TypeError(".zlink.experiment.service.v1.StatefulCapabilityList.values: object expected");
                                message.values[i] = $root.zlink.experiment.service.v1.StatefulCapability.fromObject(object.values[i], _depth + 1);
                            }
                        }
                        return message;
                    };

                    /**
                     * Creates a plain object from a StatefulCapabilityList message. Also converts values to other types if specified.
                     * @function toObject
                     * @memberof zlink.experiment.service.v1.StatefulCapabilityList
                     * @static
                     * @param {zlink.experiment.service.v1.StatefulCapabilityList} message StatefulCapabilityList
                     * @param {$protobuf.IConversionOptions} [options] Conversion options
                     * @returns {Object.<string,*>} Plain object
                     */
                    StatefulCapabilityList.toObject = function (message, options, _depth) {
                        if (!options)
                            options = {};
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var object = {};
                        if (options.arrays || options.defaults)
                            object.values = [];
                        if (message.values && message.values.length) {
                            object.values = $Array(message.values.length);
                            for (var j = 0; j < message.values.length; ++j)
                                object.values[j] = $root.zlink.experiment.service.v1.StatefulCapability.toObject(message.values[j], options, _depth + 1);
                        }
                        return object;
                    };

                    /**
                     * Converts this StatefulCapabilityList to JSON.
                     * @function toJSON
                     * @memberof zlink.experiment.service.v1.StatefulCapabilityList
                     * @instance
                     * @returns {Object.<string,*>} JSON object
                     */
                    StatefulCapabilityList.prototype.toJSON = function() {
                        return StatefulCapabilityList.toObject(this, $protobuf.util.toJSONOptions);
                    };

                    /**
                     * Gets the type url for StatefulCapabilityList
                     * @function getTypeUrl
                     * @memberof zlink.experiment.service.v1.StatefulCapabilityList
                     * @static
                     * @param {string} [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns {string} The type url
                     */
                    StatefulCapabilityList.getTypeUrl = function(prefix) {
                        if (prefix === $undefined)
                            prefix = "type.googleapis.com";
                        return prefix + "/zlink.experiment.service.v1.StatefulCapabilityList";
                    };

                    return StatefulCapabilityList;
                })();

                v1.StatefulCapability = (function() {

                    /**
                     * Properties of a StatefulCapability.
                     * @typedef {Object} zlink.experiment.service.v1.StatefulCapability.$Properties
                     * @property {number|null} [objectKind] StatefulCapability objectKind
                     * @property {string|null} [type] StatefulCapability type
                     * @property {number|null} [relocationPolicy] StatefulCapability relocationPolicy
                     * @property {number|null} [activeCapacityLimit] StatefulCapability activeCapacityLimit
                     * @property {number|null} [pendingCapacityLimit] StatefulCapability pendingCapacityLimit
                     * @property {boolean|null} [hasSnapshotAdapter] StatefulCapability hasSnapshotAdapter
                     * @property {number|Long|null} [available] StatefulCapability available
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */

                    /**
                     * Properties of a StatefulCapability.
                     * @memberof zlink.experiment.service.v1
                     * @interface IStatefulCapability
                     * @augments zlink.experiment.service.v1.StatefulCapability.$Properties
                     * @deprecated Use zlink.experiment.service.v1.StatefulCapability.$Properties instead.
                     */

                    /**
                     * Shape of a StatefulCapability.
                     * @typedef {zlink.experiment.service.v1.StatefulCapability.$Properties} zlink.experiment.service.v1.StatefulCapability.$Shape
                     */

                    /**
                     * Constructs a new StatefulCapability.
                     * @memberof zlink.experiment.service.v1
                     * @classdesc Represents a StatefulCapability.
                     * @constructor
                     * @param {zlink.experiment.service.v1.StatefulCapability.$Properties=} [properties] Properties to set
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */
                    var StatefulCapability = function (properties) {
                        if (properties)
                            for (var keys = $Object.keys(properties), i = 0; i < keys.length; ++i)
                                if (properties[keys[i]] != null && keys[i] !== "__proto__")
                                    this[keys[i]] = properties[keys[i]];
                    };

                    /**
                     * StatefulCapability objectKind.
                     * @member {number} objectKind
                     * @memberof zlink.experiment.service.v1.StatefulCapability
                     * @instance
                     */
                    StatefulCapability.prototype.objectKind = 0;

                    /**
                     * StatefulCapability type.
                     * @member {string} type
                     * @memberof zlink.experiment.service.v1.StatefulCapability
                     * @instance
                     */
                    StatefulCapability.prototype.type = "";

                    /**
                     * StatefulCapability relocationPolicy.
                     * @member {number} relocationPolicy
                     * @memberof zlink.experiment.service.v1.StatefulCapability
                     * @instance
                     */
                    StatefulCapability.prototype.relocationPolicy = 0;

                    /**
                     * StatefulCapability activeCapacityLimit.
                     * @member {number} activeCapacityLimit
                     * @memberof zlink.experiment.service.v1.StatefulCapability
                     * @instance
                     */
                    StatefulCapability.prototype.activeCapacityLimit = 0;

                    /**
                     * StatefulCapability pendingCapacityLimit.
                     * @member {number} pendingCapacityLimit
                     * @memberof zlink.experiment.service.v1.StatefulCapability
                     * @instance
                     */
                    StatefulCapability.prototype.pendingCapacityLimit = 0;

                    /**
                     * StatefulCapability hasSnapshotAdapter.
                     * @member {boolean} hasSnapshotAdapter
                     * @memberof zlink.experiment.service.v1.StatefulCapability
                     * @instance
                     */
                    StatefulCapability.prototype.hasSnapshotAdapter = false;

                    /**
                     * StatefulCapability available.
                     * @member {number|Long} available
                     * @memberof zlink.experiment.service.v1.StatefulCapability
                     * @instance
                     */
                    StatefulCapability.prototype.available = $util.Long ? $util.Long.fromBits(0,0,true) : 0;

                    /**
                     * Creates a new StatefulCapability instance using the specified properties.
                     * @function create
                     * @memberof zlink.experiment.service.v1.StatefulCapability
                     * @static
                     * @param {zlink.experiment.service.v1.StatefulCapability.$Properties=} [properties] Properties to set
                     * @returns {zlink.experiment.service.v1.StatefulCapability} StatefulCapability instance
                     * @type {{
                     *   (properties: zlink.experiment.service.v1.StatefulCapability.$Shape): zlink.experiment.service.v1.StatefulCapability & zlink.experiment.service.v1.StatefulCapability.$Shape;
                     *   (properties?: zlink.experiment.service.v1.StatefulCapability.$Properties): zlink.experiment.service.v1.StatefulCapability;
                     * }}
                     */
                    StatefulCapability.create = function(properties) {
                        return new StatefulCapability(properties);
                    };

                    /**
                     * Encodes the specified StatefulCapability message. Does not implicitly {@link zlink.experiment.service.v1.StatefulCapability.verify|verify} messages.
                     * @function encode
                     * @memberof zlink.experiment.service.v1.StatefulCapability
                     * @static
                     * @param {zlink.experiment.service.v1.StatefulCapability.$Properties} message StatefulCapability message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    StatefulCapability.encode = function (message, writer, _depth) {
                        if (!writer)
                            writer = $Writer.create();
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        if (message.objectKind != null && $Object.hasOwnProperty.call(message, "objectKind") && message.objectKind !== 0)
                            writer.uint32(/* id 1, wireType 0 =*/8).uint32(message.objectKind);
                        if (message.type != null && $Object.hasOwnProperty.call(message, "type") && message.type !== "")
                            writer.uint32(/* id 2, wireType 2 =*/18).string(message.type);
                        if (message.relocationPolicy != null && $Object.hasOwnProperty.call(message, "relocationPolicy") && message.relocationPolicy !== 0)
                            writer.uint32(/* id 3, wireType 0 =*/24).uint32(message.relocationPolicy);
                        if (message.activeCapacityLimit != null && $Object.hasOwnProperty.call(message, "activeCapacityLimit") && message.activeCapacityLimit !== 0)
                            writer.uint32(/* id 4, wireType 0 =*/32).uint32(message.activeCapacityLimit);
                        if (message.pendingCapacityLimit != null && $Object.hasOwnProperty.call(message, "pendingCapacityLimit") && message.pendingCapacityLimit !== 0)
                            writer.uint32(/* id 5, wireType 0 =*/40).uint32(message.pendingCapacityLimit);
                        if (message.hasSnapshotAdapter != null && $Object.hasOwnProperty.call(message, "hasSnapshotAdapter") && message.hasSnapshotAdapter !== false)
                            writer.uint32(/* id 6, wireType 0 =*/48).bool(message.hasSnapshotAdapter);
                        if (message.available != null && $Object.hasOwnProperty.call(message, "available") && (typeof message.available === "object" ? message.available.low || message.available.high : message.available !== 0))
                            writer.uint32(/* id 7, wireType 1 =*/57).fixed64(message.available);
                        if (message.$unknowns != null && $Object.hasOwnProperty.call(message, "$unknowns"))
                            for (var i = 0; i < message.$unknowns.length; ++i)
                                writer.raw(message.$unknowns[i]);
                        return writer;
                    };

                    /**
                     * Encodes the specified StatefulCapability message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.StatefulCapability.verify|verify} messages.
                     * @function encodeDelimited
                     * @memberof zlink.experiment.service.v1.StatefulCapability
                     * @static
                     * @param {zlink.experiment.service.v1.StatefulCapability.$Properties} message StatefulCapability message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    StatefulCapability.encodeDelimited = function(message, writer) {
                        return this.encode(message, (writer || $Writer.create()).fork()).ldelim();
                    };

                    /**
                     * Decodes a StatefulCapability message from the specified reader or buffer.
                     * @function decode
                     * @memberof zlink.experiment.service.v1.StatefulCapability
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @param {number} [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.StatefulCapability & zlink.experiment.service.v1.StatefulCapability.$Shape} StatefulCapability
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    StatefulCapability.decode = function (reader, length, _end, _depth, _target) {
                        if (!(reader instanceof $Reader))
                            reader = $Reader.create(reader);
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $Reader.recursionLimit)
                            throw $Error("max depth exceeded");
                        var end, message, value;
                        if (length === $undefined)
                            end = reader.len;
                        else {
                            end = reader.pos + length;
                            if (end > reader.len)
                                throw $RangeError("index out of range");
                            length = reader.len;
                            reader.len = end;
                        }
                        message = _target || new $root.zlink.experiment.service.v1.StatefulCapability();
                        while (reader.pos < end) {
                            var start = reader.pos;
                            var tag = reader.tag();
                            if (tag === _end) {
                                _end = $undefined;
                                break;
                            }
                            var wireType = tag & 7;
                            switch (tag >>>= 3) {
                            case 1: {
                                    if (wireType !== 0)
                                        break;
                                    if (value = reader.uint32())
                                        message.objectKind = value;
                                    else
                                        delete message.objectKind;
                                    continue;
                                }
                            case 2: {
                                    if (wireType !== 2)
                                        break;
                                    if ((value = reader.stringVerify()).length)
                                        message.type = value;
                                    else
                                        delete message.type;
                                    continue;
                                }
                            case 3: {
                                    if (wireType !== 0)
                                        break;
                                    if (value = reader.uint32())
                                        message.relocationPolicy = value;
                                    else
                                        delete message.relocationPolicy;
                                    continue;
                                }
                            case 4: {
                                    if (wireType !== 0)
                                        break;
                                    if (value = reader.uint32())
                                        message.activeCapacityLimit = value;
                                    else
                                        delete message.activeCapacityLimit;
                                    continue;
                                }
                            case 5: {
                                    if (wireType !== 0)
                                        break;
                                    if (value = reader.uint32())
                                        message.pendingCapacityLimit = value;
                                    else
                                        delete message.pendingCapacityLimit;
                                    continue;
                                }
                            case 6: {
                                    if (wireType !== 0)
                                        break;
                                    if (value = reader.bool())
                                        message.hasSnapshotAdapter = value;
                                    else
                                        delete message.hasSnapshotAdapter;
                                    continue;
                                }
                            case 7: {
                                    if (wireType !== 1)
                                        break;
                                    if (typeof (value = reader.fixed64()) === "object" ? value.low || value.high : value !== 0)
                                        message.available = value;
                                    else
                                        delete message.available;
                                    continue;
                                }
                            }
                            reader.skipType(wireType, _depth, tag);
                            if (!reader.discardUnknown) {
                                $util.makeProp(message, "$unknowns", false);
                                (message.$unknowns || (message.$unknowns = [])).push(reader.raw(start, reader.pos));
                            }
                        }
                        if (length !== $undefined) {
                            if (reader.pos !== end)
                                throw $RangeError("index out of range");
                            reader.len = length;
                        }
                        if (_end !== $undefined)
                            throw $Error("missing end group");
                        return message;
                    };

                    /**
                     * Decodes a StatefulCapability message from the specified reader or buffer, length delimited.
                     * @function decodeDelimited
                     * @memberof zlink.experiment.service.v1.StatefulCapability
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.StatefulCapability & zlink.experiment.service.v1.StatefulCapability.$Shape} StatefulCapability
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    StatefulCapability.decodeDelimited = function(reader) {
                        if (!(reader instanceof $Reader))
                            reader = new $Reader(reader);
                        return this.decode(reader, reader.size());
                    };

                    /**
                     * Verifies a StatefulCapability message.
                     * @function verify
                     * @memberof zlink.experiment.service.v1.StatefulCapability
                     * @static
                     * @param {Object.<string,*>} message Plain object to verify
                     * @returns {string|null} `null` if valid, otherwise the reason why it is not
                     */
                    StatefulCapability.verify = function (message, _depth) {
                        if (typeof message !== "object" || message === null)
                            return "object expected";
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            return "max depth exceeded";
                        if (message.objectKind != null && $Object.hasOwnProperty.call(message, "objectKind"))
                            if (!$util.isInteger(message.objectKind))
                                return "objectKind: integer expected";
                        if (message.type != null && $Object.hasOwnProperty.call(message, "type"))
                            if (!$util.isString(message.type))
                                return "type: string expected";
                        if (message.relocationPolicy != null && $Object.hasOwnProperty.call(message, "relocationPolicy"))
                            if (!$util.isInteger(message.relocationPolicy))
                                return "relocationPolicy: integer expected";
                        if (message.activeCapacityLimit != null && $Object.hasOwnProperty.call(message, "activeCapacityLimit"))
                            if (!$util.isInteger(message.activeCapacityLimit))
                                return "activeCapacityLimit: integer expected";
                        if (message.pendingCapacityLimit != null && $Object.hasOwnProperty.call(message, "pendingCapacityLimit"))
                            if (!$util.isInteger(message.pendingCapacityLimit))
                                return "pendingCapacityLimit: integer expected";
                        if (message.hasSnapshotAdapter != null && $Object.hasOwnProperty.call(message, "hasSnapshotAdapter"))
                            if (typeof message.hasSnapshotAdapter !== "boolean")
                                return "hasSnapshotAdapter: boolean expected";
                        if (message.available != null && $Object.hasOwnProperty.call(message, "available"))
                            if (!$util.isInteger(message.available) && !(message.available && $util.isInteger(message.available.low) && $util.isInteger(message.available.high)))
                                return "available: integer|Long expected";
                        return null;
                    };

                    /**
                     * Creates a StatefulCapability message from a plain object. Also converts values to their respective internal types.
                     * @function fromObject
                     * @memberof zlink.experiment.service.v1.StatefulCapability
                     * @static
                     * @param {Object.<string,*>} object Plain object
                     * @returns {zlink.experiment.service.v1.StatefulCapability} StatefulCapability
                     */
                    StatefulCapability.fromObject = function (object, _depth) {
                        if (object instanceof $root.zlink.experiment.service.v1.StatefulCapability)
                            return object;
                        if (!$util.isObject(object))
                            throw $TypeError(".zlink.experiment.service.v1.StatefulCapability: object expected");
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var message = new $root.zlink.experiment.service.v1.StatefulCapability();
                        if (object.objectKind != null)
                            if ($Number(object.objectKind) !== 0)
                                message.objectKind = object.objectKind >>> 0;
                        if (object.type != null)
                            if (typeof object.type !== "string" || object.type.length)
                                message.type = $String(object.type);
                        if (object.relocationPolicy != null)
                            if ($Number(object.relocationPolicy) !== 0)
                                message.relocationPolicy = object.relocationPolicy >>> 0;
                        if (object.activeCapacityLimit != null)
                            if ($Number(object.activeCapacityLimit) !== 0)
                                message.activeCapacityLimit = object.activeCapacityLimit >>> 0;
                        if (object.pendingCapacityLimit != null)
                            if ($Number(object.pendingCapacityLimit) !== 0)
                                message.pendingCapacityLimit = object.pendingCapacityLimit >>> 0;
                        if (object.hasSnapshotAdapter != null)
                            if (object.hasSnapshotAdapter)
                                message.hasSnapshotAdapter = $Boolean(object.hasSnapshotAdapter);
                        if (object.available != null)
                            if (typeof object.available === "object" ? object.available.low || object.available.high : $Number(object.available) !== 0)
                                if ($util.Long)
                                    message.available = $util.Long.fromValue(object.available, true);
                                else if (typeof object.available === "string")
                                    message.available = $parseInt(object.available, 10);
                                else if (typeof object.available === "number")
                                    message.available = object.available;
                                else if (typeof object.available === "object")
                                    message.available = new $util.LongBits(object.available.low >>> 0, object.available.high >>> 0).toNumber(true);
                        return message;
                    };

                    /**
                     * Creates a plain object from a StatefulCapability message. Also converts values to other types if specified.
                     * @function toObject
                     * @memberof zlink.experiment.service.v1.StatefulCapability
                     * @static
                     * @param {zlink.experiment.service.v1.StatefulCapability} message StatefulCapability
                     * @param {$protobuf.IConversionOptions} [options] Conversion options
                     * @returns {Object.<string,*>} Plain object
                     */
                    StatefulCapability.toObject = function (message, options, _depth) {
                        if (!options)
                            options = {};
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var object = {};
                        if (options.defaults) {
                            object.objectKind = 0;
                            object.type = "";
                            object.relocationPolicy = 0;
                            object.activeCapacityLimit = 0;
                            object.pendingCapacityLimit = 0;
                            object.hasSnapshotAdapter = false;
                            if ($util.Long) {
                                var long = new $util.Long(0, 0, true);
                                object.available = options.longs === $String ? long.toString() : options.longs === $Number ? long.toNumber() : typeof $BigInt !== "undefined" && options.longs === $BigInt ? long.toBigInt() : long;
                            } else
                                object.available = options.longs === $String ? "0" : typeof $BigInt !== "undefined" && options.longs === $BigInt ? $BigInt("0") : 0;
                        }
                        if (message.objectKind != null && $Object.hasOwnProperty.call(message, "objectKind"))
                            object.objectKind = message.objectKind;
                        if (message.type != null && $Object.hasOwnProperty.call(message, "type"))
                            object.type = message.type;
                        if (message.relocationPolicy != null && $Object.hasOwnProperty.call(message, "relocationPolicy"))
                            object.relocationPolicy = message.relocationPolicy;
                        if (message.activeCapacityLimit != null && $Object.hasOwnProperty.call(message, "activeCapacityLimit"))
                            object.activeCapacityLimit = message.activeCapacityLimit;
                        if (message.pendingCapacityLimit != null && $Object.hasOwnProperty.call(message, "pendingCapacityLimit"))
                            object.pendingCapacityLimit = message.pendingCapacityLimit;
                        if (message.hasSnapshotAdapter != null && $Object.hasOwnProperty.call(message, "hasSnapshotAdapter"))
                            object.hasSnapshotAdapter = message.hasSnapshotAdapter;
                        if (message.available != null && $Object.hasOwnProperty.call(message, "available"))
                            if (typeof $BigInt !== "undefined" && options.longs === $BigInt)
                                object.available = typeof message.available === "number" ? $BigInt(message.available) : $util.Long.fromBits(message.available.low >>> 0, message.available.high >>> 0, true).toBigInt();
                            else if (typeof message.available === "number")
                                object.available = options.longs === $String ? $String(message.available) : message.available;
                            else
                                object.available = options.longs === $String ? $util.Long.prototype.toString.call(message.available) : options.longs === $Number ? new $util.LongBits(message.available.low >>> 0, message.available.high >>> 0).toNumber(true) : message.available;
                        return object;
                    };

                    /**
                     * Converts this StatefulCapability to JSON.
                     * @function toJSON
                     * @memberof zlink.experiment.service.v1.StatefulCapability
                     * @instance
                     * @returns {Object.<string,*>} JSON object
                     */
                    StatefulCapability.prototype.toJSON = function() {
                        return StatefulCapability.toObject(this, $protobuf.util.toJSONOptions);
                    };

                    /**
                     * Gets the type url for StatefulCapability
                     * @function getTypeUrl
                     * @memberof zlink.experiment.service.v1.StatefulCapability
                     * @static
                     * @param {string} [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns {string} The type url
                     */
                    StatefulCapability.getTypeUrl = function(prefix) {
                        if (prefix === $undefined)
                            prefix = "type.googleapis.com";
                        return prefix + "/zlink.experiment.service.v1.StatefulCapability";
                    };

                    return StatefulCapability;
                })();

                v1.DescriptorExtension = (function() {

                    /**
                     * Properties of a DescriptorExtension.
                     * @typedef {Object} zlink.experiment.service.v1.DescriptorExtension.$Properties
                     * @property {number|null} [runtimeState] DescriptorExtension runtimeState
                     * @property {number|Long|null} [applicationVersion] DescriptorExtension applicationVersion
                     * @property {zlink.experiment.service.v1.TextList.$Properties|null} [spotTypes] DescriptorExtension spotTypes
                     * @property {zlink.experiment.service.v1.StatefulCapabilityList.$Properties|null} [statefulCapabilities] DescriptorExtension statefulCapabilities
                     * @property {string|null} [maintenanceWave] DescriptorExtension maintenanceWave
                     * @property {Array.<string>|null} [protocolCapabilities] DescriptorExtension protocolCapabilities
                     * @property {number|null} [objectRole] DescriptorExtension objectRole
                     * @property {number|null} [placementWeight] DescriptorExtension placementWeight
                     * @property {number|null} [activeCapacityLimit] DescriptorExtension activeCapacityLimit
                     * @property {number|null} [pendingCapacityLimit] DescriptorExtension pendingCapacityLimit
                     * @property {number|null} [activeCapacityUsed] DescriptorExtension activeCapacityUsed
                     * @property {number|null} [pendingCapacityUsed] DescriptorExtension pendingCapacityUsed
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */

                    /**
                     * Properties of a DescriptorExtension.
                     * @memberof zlink.experiment.service.v1
                     * @interface IDescriptorExtension
                     * @augments zlink.experiment.service.v1.DescriptorExtension.$Properties
                     * @deprecated Use zlink.experiment.service.v1.DescriptorExtension.$Properties instead.
                     */

                    /**
                     * Shape of a DescriptorExtension.
                     * @typedef {zlink.experiment.service.v1.DescriptorExtension.$Properties} zlink.experiment.service.v1.DescriptorExtension.$Shape
                     */

                    /**
                     * Constructs a new DescriptorExtension.
                     * @memberof zlink.experiment.service.v1
                     * @classdesc Represents a DescriptorExtension.
                     * @constructor
                     * @param {zlink.experiment.service.v1.DescriptorExtension.$Properties=} [properties] Properties to set
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */
                    var DescriptorExtension = function (properties) {
                        this.protocolCapabilities = [];
                        if (properties)
                            for (var keys = $Object.keys(properties), i = 0; i < keys.length; ++i)
                                if (properties[keys[i]] != null && keys[i] !== "__proto__")
                                    this[keys[i]] = properties[keys[i]];
                    };

                    /**
                     * DescriptorExtension runtimeState.
                     * @member {number} runtimeState
                     * @memberof zlink.experiment.service.v1.DescriptorExtension
                     * @instance
                     */
                    DescriptorExtension.prototype.runtimeState = 0;

                    /**
                     * DescriptorExtension applicationVersion.
                     * @member {number|Long} applicationVersion
                     * @memberof zlink.experiment.service.v1.DescriptorExtension
                     * @instance
                     */
                    DescriptorExtension.prototype.applicationVersion = $util.Long ? $util.Long.fromBits(0,0,true) : 0;

                    /**
                     * DescriptorExtension spotTypes.
                     * @member {zlink.experiment.service.v1.TextList.$Properties|null|undefined} spotTypes
                     * @memberof zlink.experiment.service.v1.DescriptorExtension
                     * @instance
                     */
                    DescriptorExtension.prototype.spotTypes = null;

                    /**
                     * DescriptorExtension statefulCapabilities.
                     * @member {zlink.experiment.service.v1.StatefulCapabilityList.$Properties|null|undefined} statefulCapabilities
                     * @memberof zlink.experiment.service.v1.DescriptorExtension
                     * @instance
                     */
                    DescriptorExtension.prototype.statefulCapabilities = null;

                    /**
                     * DescriptorExtension maintenanceWave.
                     * @member {string|null|undefined} maintenanceWave
                     * @memberof zlink.experiment.service.v1.DescriptorExtension
                     * @instance
                     */
                    DescriptorExtension.prototype.maintenanceWave = null;

                    /**
                     * DescriptorExtension protocolCapabilities.
                     * @member {Array.<string>} protocolCapabilities
                     * @memberof zlink.experiment.service.v1.DescriptorExtension
                     * @instance
                     */
                    DescriptorExtension.prototype.protocolCapabilities = $util.emptyArray;

                    /**
                     * DescriptorExtension objectRole.
                     * @member {number} objectRole
                     * @memberof zlink.experiment.service.v1.DescriptorExtension
                     * @instance
                     */
                    DescriptorExtension.prototype.objectRole = 0;

                    /**
                     * DescriptorExtension placementWeight.
                     * @member {number} placementWeight
                     * @memberof zlink.experiment.service.v1.DescriptorExtension
                     * @instance
                     */
                    DescriptorExtension.prototype.placementWeight = 0;

                    /**
                     * DescriptorExtension activeCapacityLimit.
                     * @member {number} activeCapacityLimit
                     * @memberof zlink.experiment.service.v1.DescriptorExtension
                     * @instance
                     */
                    DescriptorExtension.prototype.activeCapacityLimit = 0;

                    /**
                     * DescriptorExtension pendingCapacityLimit.
                     * @member {number} pendingCapacityLimit
                     * @memberof zlink.experiment.service.v1.DescriptorExtension
                     * @instance
                     */
                    DescriptorExtension.prototype.pendingCapacityLimit = 0;

                    /**
                     * DescriptorExtension activeCapacityUsed.
                     * @member {number} activeCapacityUsed
                     * @memberof zlink.experiment.service.v1.DescriptorExtension
                     * @instance
                     */
                    DescriptorExtension.prototype.activeCapacityUsed = 0;

                    /**
                     * DescriptorExtension pendingCapacityUsed.
                     * @member {number} pendingCapacityUsed
                     * @memberof zlink.experiment.service.v1.DescriptorExtension
                     * @instance
                     */
                    DescriptorExtension.prototype.pendingCapacityUsed = 0;

                    // OneOf field names bound to virtual getters and setters
                    var $oneOfFields;

                    // Virtual OneOf for proto3 optional field
                    $Object.defineProperty(DescriptorExtension.prototype, "_maintenanceWave", {
                        get: $util.oneOfGetter($oneOfFields = ["maintenanceWave"]),
                        set: $util.oneOfSetter($oneOfFields)
                    });

                    /**
                     * Creates a new DescriptorExtension instance using the specified properties.
                     * @function create
                     * @memberof zlink.experiment.service.v1.DescriptorExtension
                     * @static
                     * @param {zlink.experiment.service.v1.DescriptorExtension.$Properties=} [properties] Properties to set
                     * @returns {zlink.experiment.service.v1.DescriptorExtension} DescriptorExtension instance
                     * @type {{
                     *   (properties: zlink.experiment.service.v1.DescriptorExtension.$Shape): zlink.experiment.service.v1.DescriptorExtension & zlink.experiment.service.v1.DescriptorExtension.$Shape;
                     *   (properties?: zlink.experiment.service.v1.DescriptorExtension.$Properties): zlink.experiment.service.v1.DescriptorExtension;
                     * }}
                     */
                    DescriptorExtension.create = function(properties) {
                        return new DescriptorExtension(properties);
                    };

                    /**
                     * Encodes the specified DescriptorExtension message. Does not implicitly {@link zlink.experiment.service.v1.DescriptorExtension.verify|verify} messages.
                     * @function encode
                     * @memberof zlink.experiment.service.v1.DescriptorExtension
                     * @static
                     * @param {zlink.experiment.service.v1.DescriptorExtension.$Properties} message DescriptorExtension message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    DescriptorExtension.encode = function (message, writer, _depth) {
                        if (!writer)
                            writer = $Writer.create();
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        if (message.runtimeState != null && $Object.hasOwnProperty.call(message, "runtimeState") && message.runtimeState !== 0)
                            writer.uint32(/* id 1, wireType 0 =*/8).uint32(message.runtimeState);
                        if (message.applicationVersion != null && $Object.hasOwnProperty.call(message, "applicationVersion") && (typeof message.applicationVersion === "object" ? message.applicationVersion.low || message.applicationVersion.high : message.applicationVersion !== 0))
                            writer.uint32(/* id 2, wireType 0 =*/16).uint64(message.applicationVersion);
                        if (message.spotTypes != null && $Object.hasOwnProperty.call(message, "spotTypes"))
                            $root.zlink.experiment.service.v1.TextList.encode(message.spotTypes, writer.uint32(/* id 3, wireType 2 =*/26).fork(), _depth + 1).ldelim();
                        if (message.statefulCapabilities != null && $Object.hasOwnProperty.call(message, "statefulCapabilities"))
                            $root.zlink.experiment.service.v1.StatefulCapabilityList.encode(message.statefulCapabilities, writer.uint32(/* id 4, wireType 2 =*/34).fork(), _depth + 1).ldelim();
                        if (message.maintenanceWave != null && $Object.hasOwnProperty.call(message, "maintenanceWave"))
                            writer.uint32(/* id 5, wireType 2 =*/42).string(message.maintenanceWave);
                        if (message.protocolCapabilities != null && message.protocolCapabilities.length)
                            for (var i = 0; i < message.protocolCapabilities.length; ++i)
                                writer.uint32(/* id 6, wireType 2 =*/50).string(message.protocolCapabilities[i]);
                        if (message.objectRole != null && $Object.hasOwnProperty.call(message, "objectRole") && message.objectRole !== 0)
                            writer.uint32(/* id 7, wireType 0 =*/56).uint32(message.objectRole);
                        if (message.placementWeight != null && $Object.hasOwnProperty.call(message, "placementWeight") && message.placementWeight !== 0)
                            writer.uint32(/* id 8, wireType 0 =*/64).uint32(message.placementWeight);
                        if (message.activeCapacityLimit != null && $Object.hasOwnProperty.call(message, "activeCapacityLimit") && message.activeCapacityLimit !== 0)
                            writer.uint32(/* id 9, wireType 0 =*/72).uint32(message.activeCapacityLimit);
                        if (message.pendingCapacityLimit != null && $Object.hasOwnProperty.call(message, "pendingCapacityLimit") && message.pendingCapacityLimit !== 0)
                            writer.uint32(/* id 10, wireType 0 =*/80).uint32(message.pendingCapacityLimit);
                        if (message.activeCapacityUsed != null && $Object.hasOwnProperty.call(message, "activeCapacityUsed") && message.activeCapacityUsed !== 0)
                            writer.uint32(/* id 11, wireType 0 =*/88).uint32(message.activeCapacityUsed);
                        if (message.pendingCapacityUsed != null && $Object.hasOwnProperty.call(message, "pendingCapacityUsed") && message.pendingCapacityUsed !== 0)
                            writer.uint32(/* id 12, wireType 0 =*/96).uint32(message.pendingCapacityUsed);
                        if (message.$unknowns != null && $Object.hasOwnProperty.call(message, "$unknowns"))
                            for (var i = 0; i < message.$unknowns.length; ++i)
                                writer.raw(message.$unknowns[i]);
                        return writer;
                    };

                    /**
                     * Encodes the specified DescriptorExtension message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.DescriptorExtension.verify|verify} messages.
                     * @function encodeDelimited
                     * @memberof zlink.experiment.service.v1.DescriptorExtension
                     * @static
                     * @param {zlink.experiment.service.v1.DescriptorExtension.$Properties} message DescriptorExtension message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    DescriptorExtension.encodeDelimited = function(message, writer) {
                        return this.encode(message, (writer || $Writer.create()).fork()).ldelim();
                    };

                    /**
                     * Decodes a DescriptorExtension message from the specified reader or buffer.
                     * @function decode
                     * @memberof zlink.experiment.service.v1.DescriptorExtension
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @param {number} [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.DescriptorExtension & zlink.experiment.service.v1.DescriptorExtension.$Shape} DescriptorExtension
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    DescriptorExtension.decode = function (reader, length, _end, _depth, _target) {
                        if (!(reader instanceof $Reader))
                            reader = $Reader.create(reader);
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $Reader.recursionLimit)
                            throw $Error("max depth exceeded");
                        var end, message, value;
                        if (length === $undefined)
                            end = reader.len;
                        else {
                            end = reader.pos + length;
                            if (end > reader.len)
                                throw $RangeError("index out of range");
                            length = reader.len;
                            reader.len = end;
                        }
                        message = _target || new $root.zlink.experiment.service.v1.DescriptorExtension();
                        while (reader.pos < end) {
                            var start = reader.pos;
                            var tag = reader.tag();
                            if (tag === _end) {
                                _end = $undefined;
                                break;
                            }
                            var wireType = tag & 7;
                            switch (tag >>>= 3) {
                            case 1: {
                                    if (wireType !== 0)
                                        break;
                                    if (value = reader.uint32())
                                        message.runtimeState = value;
                                    else
                                        delete message.runtimeState;
                                    continue;
                                }
                            case 2: {
                                    if (wireType !== 0)
                                        break;
                                    if (typeof (value = reader.uint64()) === "object" ? value.low || value.high : value !== 0)
                                        message.applicationVersion = value;
                                    else
                                        delete message.applicationVersion;
                                    continue;
                                }
                            case 3: {
                                    if (wireType !== 2)
                                        break;
                                    message.spotTypes = $root.zlink.experiment.service.v1.TextList.decode(reader, reader.size(), $undefined, _depth + 1, message.spotTypes);
                                    continue;
                                }
                            case 4: {
                                    if (wireType !== 2)
                                        break;
                                    message.statefulCapabilities = $root.zlink.experiment.service.v1.StatefulCapabilityList.decode(reader, reader.size(), $undefined, _depth + 1, message.statefulCapabilities);
                                    continue;
                                }
                            case 5: {
                                    if (wireType !== 2)
                                        break;
                                    message.maintenanceWave = reader.stringVerify();
                                    message._maintenanceWave = "maintenanceWave";
                                    continue;
                                }
                            case 6: {
                                    if (wireType !== 2)
                                        break;
                                    if (!(message.protocolCapabilities && message.protocolCapabilities.length))
                                        message.protocolCapabilities = [];
                                    message.protocolCapabilities.push(reader.stringVerify());
                                    continue;
                                }
                            case 7: {
                                    if (wireType !== 0)
                                        break;
                                    if (value = reader.uint32())
                                        message.objectRole = value;
                                    else
                                        delete message.objectRole;
                                    continue;
                                }
                            case 8: {
                                    if (wireType !== 0)
                                        break;
                                    if (value = reader.uint32())
                                        message.placementWeight = value;
                                    else
                                        delete message.placementWeight;
                                    continue;
                                }
                            case 9: {
                                    if (wireType !== 0)
                                        break;
                                    if (value = reader.uint32())
                                        message.activeCapacityLimit = value;
                                    else
                                        delete message.activeCapacityLimit;
                                    continue;
                                }
                            case 10: {
                                    if (wireType !== 0)
                                        break;
                                    if (value = reader.uint32())
                                        message.pendingCapacityLimit = value;
                                    else
                                        delete message.pendingCapacityLimit;
                                    continue;
                                }
                            case 11: {
                                    if (wireType !== 0)
                                        break;
                                    if (value = reader.uint32())
                                        message.activeCapacityUsed = value;
                                    else
                                        delete message.activeCapacityUsed;
                                    continue;
                                }
                            case 12: {
                                    if (wireType !== 0)
                                        break;
                                    if (value = reader.uint32())
                                        message.pendingCapacityUsed = value;
                                    else
                                        delete message.pendingCapacityUsed;
                                    continue;
                                }
                            }
                            reader.skipType(wireType, _depth, tag);
                            if (!reader.discardUnknown) {
                                $util.makeProp(message, "$unknowns", false);
                                (message.$unknowns || (message.$unknowns = [])).push(reader.raw(start, reader.pos));
                            }
                        }
                        if (length !== $undefined) {
                            if (reader.pos !== end)
                                throw $RangeError("index out of range");
                            reader.len = length;
                        }
                        if (_end !== $undefined)
                            throw $Error("missing end group");
                        return message;
                    };

                    /**
                     * Decodes a DescriptorExtension message from the specified reader or buffer, length delimited.
                     * @function decodeDelimited
                     * @memberof zlink.experiment.service.v1.DescriptorExtension
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.DescriptorExtension & zlink.experiment.service.v1.DescriptorExtension.$Shape} DescriptorExtension
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    DescriptorExtension.decodeDelimited = function(reader) {
                        if (!(reader instanceof $Reader))
                            reader = new $Reader(reader);
                        return this.decode(reader, reader.size());
                    };

                    /**
                     * Verifies a DescriptorExtension message.
                     * @function verify
                     * @memberof zlink.experiment.service.v1.DescriptorExtension
                     * @static
                     * @param {Object.<string,*>} message Plain object to verify
                     * @returns {string|null} `null` if valid, otherwise the reason why it is not
                     */
                    DescriptorExtension.verify = function (message, _depth) {
                        if (typeof message !== "object" || message === null)
                            return "object expected";
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            return "max depth exceeded";
                        var properties = {};
                        if (message.runtimeState != null && $Object.hasOwnProperty.call(message, "runtimeState"))
                            if (!$util.isInteger(message.runtimeState))
                                return "runtimeState: integer expected";
                        if (message.applicationVersion != null && $Object.hasOwnProperty.call(message, "applicationVersion"))
                            if (!$util.isInteger(message.applicationVersion) && !(message.applicationVersion && $util.isInteger(message.applicationVersion.low) && $util.isInteger(message.applicationVersion.high)))
                                return "applicationVersion: integer|Long expected";
                        if (message.spotTypes != null && $Object.hasOwnProperty.call(message, "spotTypes")) {
                            var error = $root.zlink.experiment.service.v1.TextList.verify(message.spotTypes, _depth + 1);
                            if (error)
                                return "spotTypes." + error;
                        }
                        if (message.statefulCapabilities != null && $Object.hasOwnProperty.call(message, "statefulCapabilities")) {
                            var error = $root.zlink.experiment.service.v1.StatefulCapabilityList.verify(message.statefulCapabilities, _depth + 1);
                            if (error)
                                return "statefulCapabilities." + error;
                        }
                        if (message.maintenanceWave != null && $Object.hasOwnProperty.call(message, "maintenanceWave")) {
                            properties._maintenanceWave = 1;
                            if (!$util.isString(message.maintenanceWave))
                                return "maintenanceWave: string expected";
                        }
                        if (message.protocolCapabilities != null && $Object.hasOwnProperty.call(message, "protocolCapabilities")) {
                            if (!$Array.isArray(message.protocolCapabilities))
                                return "protocolCapabilities: array expected";
                            for (var i = 0; i < message.protocolCapabilities.length; ++i)
                                if (!$util.isString(message.protocolCapabilities[i]))
                                    return "protocolCapabilities: string[] expected";
                        }
                        if (message.objectRole != null && $Object.hasOwnProperty.call(message, "objectRole"))
                            if (!$util.isInteger(message.objectRole))
                                return "objectRole: integer expected";
                        if (message.placementWeight != null && $Object.hasOwnProperty.call(message, "placementWeight"))
                            if (!$util.isInteger(message.placementWeight))
                                return "placementWeight: integer expected";
                        if (message.activeCapacityLimit != null && $Object.hasOwnProperty.call(message, "activeCapacityLimit"))
                            if (!$util.isInteger(message.activeCapacityLimit))
                                return "activeCapacityLimit: integer expected";
                        if (message.pendingCapacityLimit != null && $Object.hasOwnProperty.call(message, "pendingCapacityLimit"))
                            if (!$util.isInteger(message.pendingCapacityLimit))
                                return "pendingCapacityLimit: integer expected";
                        if (message.activeCapacityUsed != null && $Object.hasOwnProperty.call(message, "activeCapacityUsed"))
                            if (!$util.isInteger(message.activeCapacityUsed))
                                return "activeCapacityUsed: integer expected";
                        if (message.pendingCapacityUsed != null && $Object.hasOwnProperty.call(message, "pendingCapacityUsed"))
                            if (!$util.isInteger(message.pendingCapacityUsed))
                                return "pendingCapacityUsed: integer expected";
                        return null;
                    };

                    /**
                     * Creates a DescriptorExtension message from a plain object. Also converts values to their respective internal types.
                     * @function fromObject
                     * @memberof zlink.experiment.service.v1.DescriptorExtension
                     * @static
                     * @param {Object.<string,*>} object Plain object
                     * @returns {zlink.experiment.service.v1.DescriptorExtension} DescriptorExtension
                     */
                    DescriptorExtension.fromObject = function (object, _depth) {
                        if (object instanceof $root.zlink.experiment.service.v1.DescriptorExtension)
                            return object;
                        if (!$util.isObject(object))
                            throw $TypeError(".zlink.experiment.service.v1.DescriptorExtension: object expected");
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var message = new $root.zlink.experiment.service.v1.DescriptorExtension();
                        if (object.runtimeState != null)
                            if ($Number(object.runtimeState) !== 0)
                                message.runtimeState = object.runtimeState >>> 0;
                        if (object.applicationVersion != null)
                            if (typeof object.applicationVersion === "object" ? object.applicationVersion.low || object.applicationVersion.high : $Number(object.applicationVersion) !== 0)
                                if ($util.Long)
                                    message.applicationVersion = $util.Long.fromValue(object.applicationVersion, true);
                                else if (typeof object.applicationVersion === "string")
                                    message.applicationVersion = $parseInt(object.applicationVersion, 10);
                                else if (typeof object.applicationVersion === "number")
                                    message.applicationVersion = object.applicationVersion;
                                else if (typeof object.applicationVersion === "object")
                                    message.applicationVersion = new $util.LongBits(object.applicationVersion.low >>> 0, object.applicationVersion.high >>> 0).toNumber(true);
                        if (object.spotTypes != null) {
                            if (!$util.isObject(object.spotTypes))
                                throw $TypeError(".zlink.experiment.service.v1.DescriptorExtension.spotTypes: object expected");
                            message.spotTypes = $root.zlink.experiment.service.v1.TextList.fromObject(object.spotTypes, _depth + 1);
                        }
                        if (object.statefulCapabilities != null) {
                            if (!$util.isObject(object.statefulCapabilities))
                                throw $TypeError(".zlink.experiment.service.v1.DescriptorExtension.statefulCapabilities: object expected");
                            message.statefulCapabilities = $root.zlink.experiment.service.v1.StatefulCapabilityList.fromObject(object.statefulCapabilities, _depth + 1);
                        }
                        if (object.maintenanceWave != null)
                            message.maintenanceWave = $String(object.maintenanceWave);
                        if (object.protocolCapabilities) {
                            if (!$Array.isArray(object.protocolCapabilities))
                                throw $TypeError(".zlink.experiment.service.v1.DescriptorExtension.protocolCapabilities: array expected");
                            message.protocolCapabilities = $Array(object.protocolCapabilities.length);
                            for (var i = 0; i < object.protocolCapabilities.length; ++i)
                                message.protocolCapabilities[i] = $String(object.protocolCapabilities[i]);
                        }
                        if (object.objectRole != null)
                            if ($Number(object.objectRole) !== 0)
                                message.objectRole = object.objectRole >>> 0;
                        if (object.placementWeight != null)
                            if ($Number(object.placementWeight) !== 0)
                                message.placementWeight = object.placementWeight >>> 0;
                        if (object.activeCapacityLimit != null)
                            if ($Number(object.activeCapacityLimit) !== 0)
                                message.activeCapacityLimit = object.activeCapacityLimit >>> 0;
                        if (object.pendingCapacityLimit != null)
                            if ($Number(object.pendingCapacityLimit) !== 0)
                                message.pendingCapacityLimit = object.pendingCapacityLimit >>> 0;
                        if (object.activeCapacityUsed != null)
                            if ($Number(object.activeCapacityUsed) !== 0)
                                message.activeCapacityUsed = object.activeCapacityUsed >>> 0;
                        if (object.pendingCapacityUsed != null)
                            if ($Number(object.pendingCapacityUsed) !== 0)
                                message.pendingCapacityUsed = object.pendingCapacityUsed >>> 0;
                        return message;
                    };

                    /**
                     * Creates a plain object from a DescriptorExtension message. Also converts values to other types if specified.
                     * @function toObject
                     * @memberof zlink.experiment.service.v1.DescriptorExtension
                     * @static
                     * @param {zlink.experiment.service.v1.DescriptorExtension} message DescriptorExtension
                     * @param {$protobuf.IConversionOptions} [options] Conversion options
                     * @returns {Object.<string,*>} Plain object
                     */
                    DescriptorExtension.toObject = function (message, options, _depth) {
                        if (!options)
                            options = {};
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var object = {};
                        if (options.arrays || options.defaults)
                            object.protocolCapabilities = [];
                        if (options.defaults) {
                            object.runtimeState = 0;
                            if ($util.Long) {
                                var long = new $util.Long(0, 0, true);
                                object.applicationVersion = options.longs === $String ? long.toString() : options.longs === $Number ? long.toNumber() : typeof $BigInt !== "undefined" && options.longs === $BigInt ? long.toBigInt() : long;
                            } else
                                object.applicationVersion = options.longs === $String ? "0" : typeof $BigInt !== "undefined" && options.longs === $BigInt ? $BigInt("0") : 0;
                            object.spotTypes = null;
                            object.statefulCapabilities = null;
                            object.objectRole = 0;
                            object.placementWeight = 0;
                            object.activeCapacityLimit = 0;
                            object.pendingCapacityLimit = 0;
                            object.activeCapacityUsed = 0;
                            object.pendingCapacityUsed = 0;
                        }
                        if (message.runtimeState != null && $Object.hasOwnProperty.call(message, "runtimeState"))
                            object.runtimeState = message.runtimeState;
                        if (message.applicationVersion != null && $Object.hasOwnProperty.call(message, "applicationVersion"))
                            if (typeof $BigInt !== "undefined" && options.longs === $BigInt)
                                object.applicationVersion = typeof message.applicationVersion === "number" ? $BigInt(message.applicationVersion) : $util.Long.fromBits(message.applicationVersion.low >>> 0, message.applicationVersion.high >>> 0, true).toBigInt();
                            else if (typeof message.applicationVersion === "number")
                                object.applicationVersion = options.longs === $String ? $String(message.applicationVersion) : message.applicationVersion;
                            else
                                object.applicationVersion = options.longs === $String ? $util.Long.prototype.toString.call(message.applicationVersion) : options.longs === $Number ? new $util.LongBits(message.applicationVersion.low >>> 0, message.applicationVersion.high >>> 0).toNumber(true) : message.applicationVersion;
                        if (message.spotTypes != null && $Object.hasOwnProperty.call(message, "spotTypes"))
                            object.spotTypes = $root.zlink.experiment.service.v1.TextList.toObject(message.spotTypes, options, _depth + 1);
                        if (message.statefulCapabilities != null && $Object.hasOwnProperty.call(message, "statefulCapabilities"))
                            object.statefulCapabilities = $root.zlink.experiment.service.v1.StatefulCapabilityList.toObject(message.statefulCapabilities, options, _depth + 1);
                        if (message.maintenanceWave != null && $Object.hasOwnProperty.call(message, "maintenanceWave"))
                            object.maintenanceWave = message.maintenanceWave;
                        if (message.protocolCapabilities && message.protocolCapabilities.length) {
                            object.protocolCapabilities = $Array(message.protocolCapabilities.length);
                            for (var j = 0; j < message.protocolCapabilities.length; ++j)
                                object.protocolCapabilities[j] = message.protocolCapabilities[j];
                        }
                        if (message.objectRole != null && $Object.hasOwnProperty.call(message, "objectRole"))
                            object.objectRole = message.objectRole;
                        if (message.placementWeight != null && $Object.hasOwnProperty.call(message, "placementWeight"))
                            object.placementWeight = message.placementWeight;
                        if (message.activeCapacityLimit != null && $Object.hasOwnProperty.call(message, "activeCapacityLimit"))
                            object.activeCapacityLimit = message.activeCapacityLimit;
                        if (message.pendingCapacityLimit != null && $Object.hasOwnProperty.call(message, "pendingCapacityLimit"))
                            object.pendingCapacityLimit = message.pendingCapacityLimit;
                        if (message.activeCapacityUsed != null && $Object.hasOwnProperty.call(message, "activeCapacityUsed"))
                            object.activeCapacityUsed = message.activeCapacityUsed;
                        if (message.pendingCapacityUsed != null && $Object.hasOwnProperty.call(message, "pendingCapacityUsed"))
                            object.pendingCapacityUsed = message.pendingCapacityUsed;
                        return object;
                    };

                    /**
                     * Converts this DescriptorExtension to JSON.
                     * @function toJSON
                     * @memberof zlink.experiment.service.v1.DescriptorExtension
                     * @instance
                     * @returns {Object.<string,*>} JSON object
                     */
                    DescriptorExtension.prototype.toJSON = function() {
                        return DescriptorExtension.toObject(this, $protobuf.util.toJSONOptions);
                    };

                    /**
                     * Gets the type url for DescriptorExtension
                     * @function getTypeUrl
                     * @memberof zlink.experiment.service.v1.DescriptorExtension
                     * @static
                     * @param {string} [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns {string} The type url
                     */
                    DescriptorExtension.getTypeUrl = function(prefix) {
                        if (prefix === $undefined)
                            prefix = "type.googleapis.com";
                        return prefix + "/zlink.experiment.service.v1.DescriptorExtension";
                    };

                    return DescriptorExtension;
                })();

                v1.RouteFence = (function() {

                    /**
                     * Properties of a RouteFence.
                     * @typedef {Object} zlink.experiment.service.v1.RouteFence.$Properties
                     * @property {string|null} [id] RouteFence id
                     * @property {number|Long|null} [generation] RouteFence generation
                     * @property {Uint8Array|null} [targetNodeRid] RouteFence targetNodeRid
                     * @property {number|Long|null} [targetNodeGeneration] RouteFence targetNodeGeneration
                     * @property {number|Long|null} [expectedAuthorityOwnerGeneration] RouteFence expectedAuthorityOwnerGeneration
                     * @property {number|Long|null} [expectedOwnerLeaseGeneration] RouteFence expectedOwnerLeaseGeneration
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */

                    /**
                     * Properties of a RouteFence.
                     * @memberof zlink.experiment.service.v1
                     * @interface IRouteFence
                     * @augments zlink.experiment.service.v1.RouteFence.$Properties
                     * @deprecated Use zlink.experiment.service.v1.RouteFence.$Properties instead.
                     */

                    /**
                     * Shape of a RouteFence.
                     * @typedef {zlink.experiment.service.v1.RouteFence.$Properties} zlink.experiment.service.v1.RouteFence.$Shape
                     */

                    /**
                     * Constructs a new RouteFence.
                     * @memberof zlink.experiment.service.v1
                     * @classdesc Represents a RouteFence.
                     * @constructor
                     * @param {zlink.experiment.service.v1.RouteFence.$Properties=} [properties] Properties to set
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */
                    var RouteFence = function (properties) {
                        if (properties)
                            for (var keys = $Object.keys(properties), i = 0; i < keys.length; ++i)
                                if (properties[keys[i]] != null && keys[i] !== "__proto__")
                                    this[keys[i]] = properties[keys[i]];
                    };

                    /**
                     * RouteFence id.
                     * @member {string} id
                     * @memberof zlink.experiment.service.v1.RouteFence
                     * @instance
                     */
                    RouteFence.prototype.id = "";

                    /**
                     * RouteFence generation.
                     * @member {number|Long} generation
                     * @memberof zlink.experiment.service.v1.RouteFence
                     * @instance
                     */
                    RouteFence.prototype.generation = $util.Long ? $util.Long.fromBits(0,0,true) : 0;

                    /**
                     * RouteFence targetNodeRid.
                     * @member {Uint8Array} targetNodeRid
                     * @memberof zlink.experiment.service.v1.RouteFence
                     * @instance
                     */
                    RouteFence.prototype.targetNodeRid = $util.newBuffer([]);

                    /**
                     * RouteFence targetNodeGeneration.
                     * @member {number|Long} targetNodeGeneration
                     * @memberof zlink.experiment.service.v1.RouteFence
                     * @instance
                     */
                    RouteFence.prototype.targetNodeGeneration = $util.Long ? $util.Long.fromBits(0,0,true) : 0;

                    /**
                     * RouteFence expectedAuthorityOwnerGeneration.
                     * @member {number|Long} expectedAuthorityOwnerGeneration
                     * @memberof zlink.experiment.service.v1.RouteFence
                     * @instance
                     */
                    RouteFence.prototype.expectedAuthorityOwnerGeneration = $util.Long ? $util.Long.fromBits(0,0,true) : 0;

                    /**
                     * RouteFence expectedOwnerLeaseGeneration.
                     * @member {number|Long} expectedOwnerLeaseGeneration
                     * @memberof zlink.experiment.service.v1.RouteFence
                     * @instance
                     */
                    RouteFence.prototype.expectedOwnerLeaseGeneration = $util.Long ? $util.Long.fromBits(0,0,true) : 0;

                    /**
                     * Creates a new RouteFence instance using the specified properties.
                     * @function create
                     * @memberof zlink.experiment.service.v1.RouteFence
                     * @static
                     * @param {zlink.experiment.service.v1.RouteFence.$Properties=} [properties] Properties to set
                     * @returns {zlink.experiment.service.v1.RouteFence} RouteFence instance
                     * @type {{
                     *   (properties: zlink.experiment.service.v1.RouteFence.$Shape): zlink.experiment.service.v1.RouteFence & zlink.experiment.service.v1.RouteFence.$Shape;
                     *   (properties?: zlink.experiment.service.v1.RouteFence.$Properties): zlink.experiment.service.v1.RouteFence;
                     * }}
                     */
                    RouteFence.create = function(properties) {
                        return new RouteFence(properties);
                    };

                    /**
                     * Encodes the specified RouteFence message. Does not implicitly {@link zlink.experiment.service.v1.RouteFence.verify|verify} messages.
                     * @function encode
                     * @memberof zlink.experiment.service.v1.RouteFence
                     * @static
                     * @param {zlink.experiment.service.v1.RouteFence.$Properties} message RouteFence message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    RouteFence.encode = function (message, writer, _depth) {
                        if (!writer)
                            writer = $Writer.create();
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        if (message.id != null && $Object.hasOwnProperty.call(message, "id") && message.id !== "")
                            writer.uint32(/* id 1, wireType 2 =*/10).string(message.id);
                        if (message.generation != null && $Object.hasOwnProperty.call(message, "generation") && (typeof message.generation === "object" ? message.generation.low || message.generation.high : message.generation !== 0))
                            writer.uint32(/* id 2, wireType 1 =*/17).fixed64(message.generation);
                        if (message.targetNodeRid != null && $Object.hasOwnProperty.call(message, "targetNodeRid") && message.targetNodeRid.length)
                            writer.uint32(/* id 3, wireType 2 =*/26).bytes(message.targetNodeRid);
                        if (message.targetNodeGeneration != null && $Object.hasOwnProperty.call(message, "targetNodeGeneration") && (typeof message.targetNodeGeneration === "object" ? message.targetNodeGeneration.low || message.targetNodeGeneration.high : message.targetNodeGeneration !== 0))
                            writer.uint32(/* id 4, wireType 1 =*/33).fixed64(message.targetNodeGeneration);
                        if (message.expectedAuthorityOwnerGeneration != null && $Object.hasOwnProperty.call(message, "expectedAuthorityOwnerGeneration") && (typeof message.expectedAuthorityOwnerGeneration === "object" ? message.expectedAuthorityOwnerGeneration.low || message.expectedAuthorityOwnerGeneration.high : message.expectedAuthorityOwnerGeneration !== 0))
                            writer.uint32(/* id 5, wireType 1 =*/41).fixed64(message.expectedAuthorityOwnerGeneration);
                        if (message.expectedOwnerLeaseGeneration != null && $Object.hasOwnProperty.call(message, "expectedOwnerLeaseGeneration") && (typeof message.expectedOwnerLeaseGeneration === "object" ? message.expectedOwnerLeaseGeneration.low || message.expectedOwnerLeaseGeneration.high : message.expectedOwnerLeaseGeneration !== 0))
                            writer.uint32(/* id 6, wireType 1 =*/49).fixed64(message.expectedOwnerLeaseGeneration);
                        if (message.$unknowns != null && $Object.hasOwnProperty.call(message, "$unknowns"))
                            for (var i = 0; i < message.$unknowns.length; ++i)
                                writer.raw(message.$unknowns[i]);
                        return writer;
                    };

                    /**
                     * Encodes the specified RouteFence message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.RouteFence.verify|verify} messages.
                     * @function encodeDelimited
                     * @memberof zlink.experiment.service.v1.RouteFence
                     * @static
                     * @param {zlink.experiment.service.v1.RouteFence.$Properties} message RouteFence message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    RouteFence.encodeDelimited = function(message, writer) {
                        return this.encode(message, (writer || $Writer.create()).fork()).ldelim();
                    };

                    /**
                     * Decodes a RouteFence message from the specified reader or buffer.
                     * @function decode
                     * @memberof zlink.experiment.service.v1.RouteFence
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @param {number} [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.RouteFence & zlink.experiment.service.v1.RouteFence.$Shape} RouteFence
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    RouteFence.decode = function (reader, length, _end, _depth, _target) {
                        if (!(reader instanceof $Reader))
                            reader = $Reader.create(reader);
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $Reader.recursionLimit)
                            throw $Error("max depth exceeded");
                        var end, message, value;
                        if (length === $undefined)
                            end = reader.len;
                        else {
                            end = reader.pos + length;
                            if (end > reader.len)
                                throw $RangeError("index out of range");
                            length = reader.len;
                            reader.len = end;
                        }
                        message = _target || new $root.zlink.experiment.service.v1.RouteFence();
                        while (reader.pos < end) {
                            var start = reader.pos;
                            var tag = reader.tag();
                            if (tag === _end) {
                                _end = $undefined;
                                break;
                            }
                            var wireType = tag & 7;
                            switch (tag >>>= 3) {
                            case 1: {
                                    if (wireType !== 2)
                                        break;
                                    if ((value = reader.stringVerify()).length)
                                        message.id = value;
                                    else
                                        delete message.id;
                                    continue;
                                }
                            case 2: {
                                    if (wireType !== 1)
                                        break;
                                    if (typeof (value = reader.fixed64()) === "object" ? value.low || value.high : value !== 0)
                                        message.generation = value;
                                    else
                                        delete message.generation;
                                    continue;
                                }
                            case 3: {
                                    if (wireType !== 2)
                                        break;
                                    if ((value = reader.bytes()).length)
                                        message.targetNodeRid = value;
                                    else
                                        delete message.targetNodeRid;
                                    continue;
                                }
                            case 4: {
                                    if (wireType !== 1)
                                        break;
                                    if (typeof (value = reader.fixed64()) === "object" ? value.low || value.high : value !== 0)
                                        message.targetNodeGeneration = value;
                                    else
                                        delete message.targetNodeGeneration;
                                    continue;
                                }
                            case 5: {
                                    if (wireType !== 1)
                                        break;
                                    if (typeof (value = reader.fixed64()) === "object" ? value.low || value.high : value !== 0)
                                        message.expectedAuthorityOwnerGeneration = value;
                                    else
                                        delete message.expectedAuthorityOwnerGeneration;
                                    continue;
                                }
                            case 6: {
                                    if (wireType !== 1)
                                        break;
                                    if (typeof (value = reader.fixed64()) === "object" ? value.low || value.high : value !== 0)
                                        message.expectedOwnerLeaseGeneration = value;
                                    else
                                        delete message.expectedOwnerLeaseGeneration;
                                    continue;
                                }
                            }
                            reader.skipType(wireType, _depth, tag);
                            if (!reader.discardUnknown) {
                                $util.makeProp(message, "$unknowns", false);
                                (message.$unknowns || (message.$unknowns = [])).push(reader.raw(start, reader.pos));
                            }
                        }
                        if (length !== $undefined) {
                            if (reader.pos !== end)
                                throw $RangeError("index out of range");
                            reader.len = length;
                        }
                        if (_end !== $undefined)
                            throw $Error("missing end group");
                        return message;
                    };

                    /**
                     * Decodes a RouteFence message from the specified reader or buffer, length delimited.
                     * @function decodeDelimited
                     * @memberof zlink.experiment.service.v1.RouteFence
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.RouteFence & zlink.experiment.service.v1.RouteFence.$Shape} RouteFence
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    RouteFence.decodeDelimited = function(reader) {
                        if (!(reader instanceof $Reader))
                            reader = new $Reader(reader);
                        return this.decode(reader, reader.size());
                    };

                    /**
                     * Verifies a RouteFence message.
                     * @function verify
                     * @memberof zlink.experiment.service.v1.RouteFence
                     * @static
                     * @param {Object.<string,*>} message Plain object to verify
                     * @returns {string|null} `null` if valid, otherwise the reason why it is not
                     */
                    RouteFence.verify = function (message, _depth) {
                        if (typeof message !== "object" || message === null)
                            return "object expected";
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            return "max depth exceeded";
                        if (message.id != null && $Object.hasOwnProperty.call(message, "id"))
                            if (!$util.isString(message.id))
                                return "id: string expected";
                        if (message.generation != null && $Object.hasOwnProperty.call(message, "generation"))
                            if (!$util.isInteger(message.generation) && !(message.generation && $util.isInteger(message.generation.low) && $util.isInteger(message.generation.high)))
                                return "generation: integer|Long expected";
                        if (message.targetNodeRid != null && $Object.hasOwnProperty.call(message, "targetNodeRid"))
                            if (!(message.targetNodeRid && typeof message.targetNodeRid.length === "number" || $util.isString(message.targetNodeRid)))
                                return "targetNodeRid: buffer expected";
                        if (message.targetNodeGeneration != null && $Object.hasOwnProperty.call(message, "targetNodeGeneration"))
                            if (!$util.isInteger(message.targetNodeGeneration) && !(message.targetNodeGeneration && $util.isInteger(message.targetNodeGeneration.low) && $util.isInteger(message.targetNodeGeneration.high)))
                                return "targetNodeGeneration: integer|Long expected";
                        if (message.expectedAuthorityOwnerGeneration != null && $Object.hasOwnProperty.call(message, "expectedAuthorityOwnerGeneration"))
                            if (!$util.isInteger(message.expectedAuthorityOwnerGeneration) && !(message.expectedAuthorityOwnerGeneration && $util.isInteger(message.expectedAuthorityOwnerGeneration.low) && $util.isInteger(message.expectedAuthorityOwnerGeneration.high)))
                                return "expectedAuthorityOwnerGeneration: integer|Long expected";
                        if (message.expectedOwnerLeaseGeneration != null && $Object.hasOwnProperty.call(message, "expectedOwnerLeaseGeneration"))
                            if (!$util.isInteger(message.expectedOwnerLeaseGeneration) && !(message.expectedOwnerLeaseGeneration && $util.isInteger(message.expectedOwnerLeaseGeneration.low) && $util.isInteger(message.expectedOwnerLeaseGeneration.high)))
                                return "expectedOwnerLeaseGeneration: integer|Long expected";
                        return null;
                    };

                    /**
                     * Creates a RouteFence message from a plain object. Also converts values to their respective internal types.
                     * @function fromObject
                     * @memberof zlink.experiment.service.v1.RouteFence
                     * @static
                     * @param {Object.<string,*>} object Plain object
                     * @returns {zlink.experiment.service.v1.RouteFence} RouteFence
                     */
                    RouteFence.fromObject = function (object, _depth) {
                        if (object instanceof $root.zlink.experiment.service.v1.RouteFence)
                            return object;
                        if (!$util.isObject(object))
                            throw $TypeError(".zlink.experiment.service.v1.RouteFence: object expected");
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var message = new $root.zlink.experiment.service.v1.RouteFence();
                        if (object.id != null)
                            if (typeof object.id !== "string" || object.id.length)
                                message.id = $String(object.id);
                        if (object.generation != null)
                            if (typeof object.generation === "object" ? object.generation.low || object.generation.high : $Number(object.generation) !== 0)
                                if ($util.Long)
                                    message.generation = $util.Long.fromValue(object.generation, true);
                                else if (typeof object.generation === "string")
                                    message.generation = $parseInt(object.generation, 10);
                                else if (typeof object.generation === "number")
                                    message.generation = object.generation;
                                else if (typeof object.generation === "object")
                                    message.generation = new $util.LongBits(object.generation.low >>> 0, object.generation.high >>> 0).toNumber(true);
                        if (object.targetNodeRid != null)
                            if (object.targetNodeRid.length)
                                if (typeof object.targetNodeRid === "string")
                                    $util.base64.decode(object.targetNodeRid, message.targetNodeRid = $util.newBuffer($util.base64.length(object.targetNodeRid)), 0);
                                else if (object.targetNodeRid.length >= 0)
                                    message.targetNodeRid = object.targetNodeRid;
                        if (object.targetNodeGeneration != null)
                            if (typeof object.targetNodeGeneration === "object" ? object.targetNodeGeneration.low || object.targetNodeGeneration.high : $Number(object.targetNodeGeneration) !== 0)
                                if ($util.Long)
                                    message.targetNodeGeneration = $util.Long.fromValue(object.targetNodeGeneration, true);
                                else if (typeof object.targetNodeGeneration === "string")
                                    message.targetNodeGeneration = $parseInt(object.targetNodeGeneration, 10);
                                else if (typeof object.targetNodeGeneration === "number")
                                    message.targetNodeGeneration = object.targetNodeGeneration;
                                else if (typeof object.targetNodeGeneration === "object")
                                    message.targetNodeGeneration = new $util.LongBits(object.targetNodeGeneration.low >>> 0, object.targetNodeGeneration.high >>> 0).toNumber(true);
                        if (object.expectedAuthorityOwnerGeneration != null)
                            if (typeof object.expectedAuthorityOwnerGeneration === "object" ? object.expectedAuthorityOwnerGeneration.low || object.expectedAuthorityOwnerGeneration.high : $Number(object.expectedAuthorityOwnerGeneration) !== 0)
                                if ($util.Long)
                                    message.expectedAuthorityOwnerGeneration = $util.Long.fromValue(object.expectedAuthorityOwnerGeneration, true);
                                else if (typeof object.expectedAuthorityOwnerGeneration === "string")
                                    message.expectedAuthorityOwnerGeneration = $parseInt(object.expectedAuthorityOwnerGeneration, 10);
                                else if (typeof object.expectedAuthorityOwnerGeneration === "number")
                                    message.expectedAuthorityOwnerGeneration = object.expectedAuthorityOwnerGeneration;
                                else if (typeof object.expectedAuthorityOwnerGeneration === "object")
                                    message.expectedAuthorityOwnerGeneration = new $util.LongBits(object.expectedAuthorityOwnerGeneration.low >>> 0, object.expectedAuthorityOwnerGeneration.high >>> 0).toNumber(true);
                        if (object.expectedOwnerLeaseGeneration != null)
                            if (typeof object.expectedOwnerLeaseGeneration === "object" ? object.expectedOwnerLeaseGeneration.low || object.expectedOwnerLeaseGeneration.high : $Number(object.expectedOwnerLeaseGeneration) !== 0)
                                if ($util.Long)
                                    message.expectedOwnerLeaseGeneration = $util.Long.fromValue(object.expectedOwnerLeaseGeneration, true);
                                else if (typeof object.expectedOwnerLeaseGeneration === "string")
                                    message.expectedOwnerLeaseGeneration = $parseInt(object.expectedOwnerLeaseGeneration, 10);
                                else if (typeof object.expectedOwnerLeaseGeneration === "number")
                                    message.expectedOwnerLeaseGeneration = object.expectedOwnerLeaseGeneration;
                                else if (typeof object.expectedOwnerLeaseGeneration === "object")
                                    message.expectedOwnerLeaseGeneration = new $util.LongBits(object.expectedOwnerLeaseGeneration.low >>> 0, object.expectedOwnerLeaseGeneration.high >>> 0).toNumber(true);
                        return message;
                    };

                    /**
                     * Creates a plain object from a RouteFence message. Also converts values to other types if specified.
                     * @function toObject
                     * @memberof zlink.experiment.service.v1.RouteFence
                     * @static
                     * @param {zlink.experiment.service.v1.RouteFence} message RouteFence
                     * @param {$protobuf.IConversionOptions} [options] Conversion options
                     * @returns {Object.<string,*>} Plain object
                     */
                    RouteFence.toObject = function (message, options, _depth) {
                        if (!options)
                            options = {};
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var object = {};
                        if (options.defaults) {
                            object.id = "";
                            if ($util.Long) {
                                var long = new $util.Long(0, 0, true);
                                object.generation = options.longs === $String ? long.toString() : options.longs === $Number ? long.toNumber() : typeof $BigInt !== "undefined" && options.longs === $BigInt ? long.toBigInt() : long;
                            } else
                                object.generation = options.longs === $String ? "0" : typeof $BigInt !== "undefined" && options.longs === $BigInt ? $BigInt("0") : 0;
                            if (options.bytes === $String)
                                object.targetNodeRid = "";
                            else {
                                object.targetNodeRid = [];
                                if (options.bytes !== $Array)
                                    object.targetNodeRid = $util.newBuffer(object.targetNodeRid);
                            }
                            if ($util.Long) {
                                var long = new $util.Long(0, 0, true);
                                object.targetNodeGeneration = options.longs === $String ? long.toString() : options.longs === $Number ? long.toNumber() : typeof $BigInt !== "undefined" && options.longs === $BigInt ? long.toBigInt() : long;
                            } else
                                object.targetNodeGeneration = options.longs === $String ? "0" : typeof $BigInt !== "undefined" && options.longs === $BigInt ? $BigInt("0") : 0;
                            if ($util.Long) {
                                var long = new $util.Long(0, 0, true);
                                object.expectedAuthorityOwnerGeneration = options.longs === $String ? long.toString() : options.longs === $Number ? long.toNumber() : typeof $BigInt !== "undefined" && options.longs === $BigInt ? long.toBigInt() : long;
                            } else
                                object.expectedAuthorityOwnerGeneration = options.longs === $String ? "0" : typeof $BigInt !== "undefined" && options.longs === $BigInt ? $BigInt("0") : 0;
                            if ($util.Long) {
                                var long = new $util.Long(0, 0, true);
                                object.expectedOwnerLeaseGeneration = options.longs === $String ? long.toString() : options.longs === $Number ? long.toNumber() : typeof $BigInt !== "undefined" && options.longs === $BigInt ? long.toBigInt() : long;
                            } else
                                object.expectedOwnerLeaseGeneration = options.longs === $String ? "0" : typeof $BigInt !== "undefined" && options.longs === $BigInt ? $BigInt("0") : 0;
                        }
                        if (message.id != null && $Object.hasOwnProperty.call(message, "id"))
                            object.id = message.id;
                        if (message.generation != null && $Object.hasOwnProperty.call(message, "generation"))
                            if (typeof $BigInt !== "undefined" && options.longs === $BigInt)
                                object.generation = typeof message.generation === "number" ? $BigInt(message.generation) : $util.Long.fromBits(message.generation.low >>> 0, message.generation.high >>> 0, true).toBigInt();
                            else if (typeof message.generation === "number")
                                object.generation = options.longs === $String ? $String(message.generation) : message.generation;
                            else
                                object.generation = options.longs === $String ? $util.Long.prototype.toString.call(message.generation) : options.longs === $Number ? new $util.LongBits(message.generation.low >>> 0, message.generation.high >>> 0).toNumber(true) : message.generation;
                        if (message.targetNodeRid != null && $Object.hasOwnProperty.call(message, "targetNodeRid"))
                            object.targetNodeRid = options.bytes === $String ? $util.base64.encode(message.targetNodeRid, 0, message.targetNodeRid.length) : options.bytes === $Array ? $Array.prototype.slice.call(message.targetNodeRid) : message.targetNodeRid;
                        if (message.targetNodeGeneration != null && $Object.hasOwnProperty.call(message, "targetNodeGeneration"))
                            if (typeof $BigInt !== "undefined" && options.longs === $BigInt)
                                object.targetNodeGeneration = typeof message.targetNodeGeneration === "number" ? $BigInt(message.targetNodeGeneration) : $util.Long.fromBits(message.targetNodeGeneration.low >>> 0, message.targetNodeGeneration.high >>> 0, true).toBigInt();
                            else if (typeof message.targetNodeGeneration === "number")
                                object.targetNodeGeneration = options.longs === $String ? $String(message.targetNodeGeneration) : message.targetNodeGeneration;
                            else
                                object.targetNodeGeneration = options.longs === $String ? $util.Long.prototype.toString.call(message.targetNodeGeneration) : options.longs === $Number ? new $util.LongBits(message.targetNodeGeneration.low >>> 0, message.targetNodeGeneration.high >>> 0).toNumber(true) : message.targetNodeGeneration;
                        if (message.expectedAuthorityOwnerGeneration != null && $Object.hasOwnProperty.call(message, "expectedAuthorityOwnerGeneration"))
                            if (typeof $BigInt !== "undefined" && options.longs === $BigInt)
                                object.expectedAuthorityOwnerGeneration = typeof message.expectedAuthorityOwnerGeneration === "number" ? $BigInt(message.expectedAuthorityOwnerGeneration) : $util.Long.fromBits(message.expectedAuthorityOwnerGeneration.low >>> 0, message.expectedAuthorityOwnerGeneration.high >>> 0, true).toBigInt();
                            else if (typeof message.expectedAuthorityOwnerGeneration === "number")
                                object.expectedAuthorityOwnerGeneration = options.longs === $String ? $String(message.expectedAuthorityOwnerGeneration) : message.expectedAuthorityOwnerGeneration;
                            else
                                object.expectedAuthorityOwnerGeneration = options.longs === $String ? $util.Long.prototype.toString.call(message.expectedAuthorityOwnerGeneration) : options.longs === $Number ? new $util.LongBits(message.expectedAuthorityOwnerGeneration.low >>> 0, message.expectedAuthorityOwnerGeneration.high >>> 0).toNumber(true) : message.expectedAuthorityOwnerGeneration;
                        if (message.expectedOwnerLeaseGeneration != null && $Object.hasOwnProperty.call(message, "expectedOwnerLeaseGeneration"))
                            if (typeof $BigInt !== "undefined" && options.longs === $BigInt)
                                object.expectedOwnerLeaseGeneration = typeof message.expectedOwnerLeaseGeneration === "number" ? $BigInt(message.expectedOwnerLeaseGeneration) : $util.Long.fromBits(message.expectedOwnerLeaseGeneration.low >>> 0, message.expectedOwnerLeaseGeneration.high >>> 0, true).toBigInt();
                            else if (typeof message.expectedOwnerLeaseGeneration === "number")
                                object.expectedOwnerLeaseGeneration = options.longs === $String ? $String(message.expectedOwnerLeaseGeneration) : message.expectedOwnerLeaseGeneration;
                            else
                                object.expectedOwnerLeaseGeneration = options.longs === $String ? $util.Long.prototype.toString.call(message.expectedOwnerLeaseGeneration) : options.longs === $Number ? new $util.LongBits(message.expectedOwnerLeaseGeneration.low >>> 0, message.expectedOwnerLeaseGeneration.high >>> 0).toNumber(true) : message.expectedOwnerLeaseGeneration;
                        return object;
                    };

                    /**
                     * Converts this RouteFence to JSON.
                     * @function toJSON
                     * @memberof zlink.experiment.service.v1.RouteFence
                     * @instance
                     * @returns {Object.<string,*>} JSON object
                     */
                    RouteFence.prototype.toJSON = function() {
                        return RouteFence.toObject(this, $protobuf.util.toJSONOptions);
                    };

                    /**
                     * Gets the type url for RouteFence
                     * @function getTypeUrl
                     * @memberof zlink.experiment.service.v1.RouteFence
                     * @static
                     * @param {string} [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns {string} The type url
                     */
                    RouteFence.getTypeUrl = function(prefix) {
                        if (prefix === $undefined)
                            prefix = "type.googleapis.com";
                        return prefix + "/zlink.experiment.service.v1.RouteFence";
                    };

                    return RouteFence;
                })();

                v1.ApplicationPayload = (function() {

                    /**
                     * Properties of an ApplicationPayload.
                     * @typedef {Object} zlink.experiment.service.v1.ApplicationPayload.$Properties
                     * @property {string|null} [packetName] ApplicationPayload packetName
                     * @property {string|null} [contentType] ApplicationPayload contentType
                     * @property {Uint8Array|null} [payload] ApplicationPayload payload
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */

                    /**
                     * Properties of an ApplicationPayload.
                     * @memberof zlink.experiment.service.v1
                     * @interface IApplicationPayload
                     * @augments zlink.experiment.service.v1.ApplicationPayload.$Properties
                     * @deprecated Use zlink.experiment.service.v1.ApplicationPayload.$Properties instead.
                     */

                    /**
                     * Shape of an ApplicationPayload.
                     * @typedef {zlink.experiment.service.v1.ApplicationPayload.$Properties} zlink.experiment.service.v1.ApplicationPayload.$Shape
                     */

                    /**
                     * Constructs a new ApplicationPayload.
                     * @memberof zlink.experiment.service.v1
                     * @classdesc Represents an ApplicationPayload.
                     * @constructor
                     * @param {zlink.experiment.service.v1.ApplicationPayload.$Properties=} [properties] Properties to set
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */
                    var ApplicationPayload = function (properties) {
                        if (properties)
                            for (var keys = $Object.keys(properties), i = 0; i < keys.length; ++i)
                                if (properties[keys[i]] != null && keys[i] !== "__proto__")
                                    this[keys[i]] = properties[keys[i]];
                    };

                    /**
                     * ApplicationPayload packetName.
                     * @member {string} packetName
                     * @memberof zlink.experiment.service.v1.ApplicationPayload
                     * @instance
                     */
                    ApplicationPayload.prototype.packetName = "";

                    /**
                     * ApplicationPayload contentType.
                     * @member {string} contentType
                     * @memberof zlink.experiment.service.v1.ApplicationPayload
                     * @instance
                     */
                    ApplicationPayload.prototype.contentType = "";

                    /**
                     * ApplicationPayload payload.
                     * @member {Uint8Array} payload
                     * @memberof zlink.experiment.service.v1.ApplicationPayload
                     * @instance
                     */
                    ApplicationPayload.prototype.payload = $util.newBuffer([]);

                    /**
                     * Creates a new ApplicationPayload instance using the specified properties.
                     * @function create
                     * @memberof zlink.experiment.service.v1.ApplicationPayload
                     * @static
                     * @param {zlink.experiment.service.v1.ApplicationPayload.$Properties=} [properties] Properties to set
                     * @returns {zlink.experiment.service.v1.ApplicationPayload} ApplicationPayload instance
                     * @type {{
                     *   (properties: zlink.experiment.service.v1.ApplicationPayload.$Shape): zlink.experiment.service.v1.ApplicationPayload & zlink.experiment.service.v1.ApplicationPayload.$Shape;
                     *   (properties?: zlink.experiment.service.v1.ApplicationPayload.$Properties): zlink.experiment.service.v1.ApplicationPayload;
                     * }}
                     */
                    ApplicationPayload.create = function(properties) {
                        return new ApplicationPayload(properties);
                    };

                    /**
                     * Encodes the specified ApplicationPayload message. Does not implicitly {@link zlink.experiment.service.v1.ApplicationPayload.verify|verify} messages.
                     * @function encode
                     * @memberof zlink.experiment.service.v1.ApplicationPayload
                     * @static
                     * @param {zlink.experiment.service.v1.ApplicationPayload.$Properties} message ApplicationPayload message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    ApplicationPayload.encode = function (message, writer, _depth) {
                        if (!writer)
                            writer = $Writer.create();
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        if (message.packetName != null && $Object.hasOwnProperty.call(message, "packetName") && message.packetName !== "")
                            writer.uint32(/* id 1, wireType 2 =*/10).string(message.packetName);
                        if (message.contentType != null && $Object.hasOwnProperty.call(message, "contentType") && message.contentType !== "")
                            writer.uint32(/* id 2, wireType 2 =*/18).string(message.contentType);
                        if (message.payload != null && $Object.hasOwnProperty.call(message, "payload") && message.payload.length)
                            writer.uint32(/* id 3, wireType 2 =*/26).bytes(message.payload);
                        if (message.$unknowns != null && $Object.hasOwnProperty.call(message, "$unknowns"))
                            for (var i = 0; i < message.$unknowns.length; ++i)
                                writer.raw(message.$unknowns[i]);
                        return writer;
                    };

                    /**
                     * Encodes the specified ApplicationPayload message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.ApplicationPayload.verify|verify} messages.
                     * @function encodeDelimited
                     * @memberof zlink.experiment.service.v1.ApplicationPayload
                     * @static
                     * @param {zlink.experiment.service.v1.ApplicationPayload.$Properties} message ApplicationPayload message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    ApplicationPayload.encodeDelimited = function(message, writer) {
                        return this.encode(message, (writer || $Writer.create()).fork()).ldelim();
                    };

                    /**
                     * Decodes an ApplicationPayload message from the specified reader or buffer.
                     * @function decode
                     * @memberof zlink.experiment.service.v1.ApplicationPayload
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @param {number} [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.ApplicationPayload & zlink.experiment.service.v1.ApplicationPayload.$Shape} ApplicationPayload
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    ApplicationPayload.decode = function (reader, length, _end, _depth, _target) {
                        if (!(reader instanceof $Reader))
                            reader = $Reader.create(reader);
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $Reader.recursionLimit)
                            throw $Error("max depth exceeded");
                        var end, message, value;
                        if (length === $undefined)
                            end = reader.len;
                        else {
                            end = reader.pos + length;
                            if (end > reader.len)
                                throw $RangeError("index out of range");
                            length = reader.len;
                            reader.len = end;
                        }
                        message = _target || new $root.zlink.experiment.service.v1.ApplicationPayload();
                        while (reader.pos < end) {
                            var start = reader.pos;
                            var tag = reader.tag();
                            if (tag === _end) {
                                _end = $undefined;
                                break;
                            }
                            var wireType = tag & 7;
                            switch (tag >>>= 3) {
                            case 1: {
                                    if (wireType !== 2)
                                        break;
                                    if ((value = reader.stringVerify()).length)
                                        message.packetName = value;
                                    else
                                        delete message.packetName;
                                    continue;
                                }
                            case 2: {
                                    if (wireType !== 2)
                                        break;
                                    if ((value = reader.stringVerify()).length)
                                        message.contentType = value;
                                    else
                                        delete message.contentType;
                                    continue;
                                }
                            case 3: {
                                    if (wireType !== 2)
                                        break;
                                    if ((value = reader.bytes()).length)
                                        message.payload = value;
                                    else
                                        delete message.payload;
                                    continue;
                                }
                            }
                            reader.skipType(wireType, _depth, tag);
                            if (!reader.discardUnknown) {
                                $util.makeProp(message, "$unknowns", false);
                                (message.$unknowns || (message.$unknowns = [])).push(reader.raw(start, reader.pos));
                            }
                        }
                        if (length !== $undefined) {
                            if (reader.pos !== end)
                                throw $RangeError("index out of range");
                            reader.len = length;
                        }
                        if (_end !== $undefined)
                            throw $Error("missing end group");
                        return message;
                    };

                    /**
                     * Decodes an ApplicationPayload message from the specified reader or buffer, length delimited.
                     * @function decodeDelimited
                     * @memberof zlink.experiment.service.v1.ApplicationPayload
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.ApplicationPayload & zlink.experiment.service.v1.ApplicationPayload.$Shape} ApplicationPayload
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    ApplicationPayload.decodeDelimited = function(reader) {
                        if (!(reader instanceof $Reader))
                            reader = new $Reader(reader);
                        return this.decode(reader, reader.size());
                    };

                    /**
                     * Verifies an ApplicationPayload message.
                     * @function verify
                     * @memberof zlink.experiment.service.v1.ApplicationPayload
                     * @static
                     * @param {Object.<string,*>} message Plain object to verify
                     * @returns {string|null} `null` if valid, otherwise the reason why it is not
                     */
                    ApplicationPayload.verify = function (message, _depth) {
                        if (typeof message !== "object" || message === null)
                            return "object expected";
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            return "max depth exceeded";
                        if (message.packetName != null && $Object.hasOwnProperty.call(message, "packetName"))
                            if (!$util.isString(message.packetName))
                                return "packetName: string expected";
                        if (message.contentType != null && $Object.hasOwnProperty.call(message, "contentType"))
                            if (!$util.isString(message.contentType))
                                return "contentType: string expected";
                        if (message.payload != null && $Object.hasOwnProperty.call(message, "payload"))
                            if (!(message.payload && typeof message.payload.length === "number" || $util.isString(message.payload)))
                                return "payload: buffer expected";
                        return null;
                    };

                    /**
                     * Creates an ApplicationPayload message from a plain object. Also converts values to their respective internal types.
                     * @function fromObject
                     * @memberof zlink.experiment.service.v1.ApplicationPayload
                     * @static
                     * @param {Object.<string,*>} object Plain object
                     * @returns {zlink.experiment.service.v1.ApplicationPayload} ApplicationPayload
                     */
                    ApplicationPayload.fromObject = function (object, _depth) {
                        if (object instanceof $root.zlink.experiment.service.v1.ApplicationPayload)
                            return object;
                        if (!$util.isObject(object))
                            throw $TypeError(".zlink.experiment.service.v1.ApplicationPayload: object expected");
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var message = new $root.zlink.experiment.service.v1.ApplicationPayload();
                        if (object.packetName != null)
                            if (typeof object.packetName !== "string" || object.packetName.length)
                                message.packetName = $String(object.packetName);
                        if (object.contentType != null)
                            if (typeof object.contentType !== "string" || object.contentType.length)
                                message.contentType = $String(object.contentType);
                        if (object.payload != null)
                            if (object.payload.length)
                                if (typeof object.payload === "string")
                                    $util.base64.decode(object.payload, message.payload = $util.newBuffer($util.base64.length(object.payload)), 0);
                                else if (object.payload.length >= 0)
                                    message.payload = object.payload;
                        return message;
                    };

                    /**
                     * Creates a plain object from an ApplicationPayload message. Also converts values to other types if specified.
                     * @function toObject
                     * @memberof zlink.experiment.service.v1.ApplicationPayload
                     * @static
                     * @param {zlink.experiment.service.v1.ApplicationPayload} message ApplicationPayload
                     * @param {$protobuf.IConversionOptions} [options] Conversion options
                     * @returns {Object.<string,*>} Plain object
                     */
                    ApplicationPayload.toObject = function (message, options, _depth) {
                        if (!options)
                            options = {};
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var object = {};
                        if (options.defaults) {
                            object.packetName = "";
                            object.contentType = "";
                            if (options.bytes === $String)
                                object.payload = "";
                            else {
                                object.payload = [];
                                if (options.bytes !== $Array)
                                    object.payload = $util.newBuffer(object.payload);
                            }
                        }
                        if (message.packetName != null && $Object.hasOwnProperty.call(message, "packetName"))
                            object.packetName = message.packetName;
                        if (message.contentType != null && $Object.hasOwnProperty.call(message, "contentType"))
                            object.contentType = message.contentType;
                        if (message.payload != null && $Object.hasOwnProperty.call(message, "payload"))
                            object.payload = options.bytes === $String ? $util.base64.encode(message.payload, 0, message.payload.length) : options.bytes === $Array ? $Array.prototype.slice.call(message.payload) : message.payload;
                        return object;
                    };

                    /**
                     * Converts this ApplicationPayload to JSON.
                     * @function toJSON
                     * @memberof zlink.experiment.service.v1.ApplicationPayload
                     * @instance
                     * @returns {Object.<string,*>} JSON object
                     */
                    ApplicationPayload.prototype.toJSON = function() {
                        return ApplicationPayload.toObject(this, $protobuf.util.toJSONOptions);
                    };

                    /**
                     * Gets the type url for ApplicationPayload
                     * @function getTypeUrl
                     * @memberof zlink.experiment.service.v1.ApplicationPayload
                     * @static
                     * @param {string} [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns {string} The type url
                     */
                    ApplicationPayload.getTypeUrl = function(prefix) {
                        if (prefix === $undefined)
                            prefix = "type.googleapis.com";
                        return prefix + "/zlink.experiment.service.v1.ApplicationPayload";
                    };

                    return ApplicationPayload;
                })();

                v1.CoordinatorFence = (function() {

                    /**
                     * Properties of a CoordinatorFence.
                     * @typedef {Object} zlink.experiment.service.v1.CoordinatorFence.$Properties
                     * @property {string|null} [ownerId] CoordinatorFence ownerId
                     * @property {number|Long|null} [leaseGeneration] CoordinatorFence leaseGeneration
                     * @property {Uint8Array|null} [nodeRid] CoordinatorFence nodeRid
                     * @property {number|Long|null} [nodeGeneration] CoordinatorFence nodeGeneration
                     * @property {string|null} [expectedStoreVersion] CoordinatorFence expectedStoreVersion
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */

                    /**
                     * Properties of a CoordinatorFence.
                     * @memberof zlink.experiment.service.v1
                     * @interface ICoordinatorFence
                     * @augments zlink.experiment.service.v1.CoordinatorFence.$Properties
                     * @deprecated Use zlink.experiment.service.v1.CoordinatorFence.$Properties instead.
                     */

                    /**
                     * Shape of a CoordinatorFence.
                     * @typedef {zlink.experiment.service.v1.CoordinatorFence.$Properties} zlink.experiment.service.v1.CoordinatorFence.$Shape
                     */

                    /**
                     * Constructs a new CoordinatorFence.
                     * @memberof zlink.experiment.service.v1
                     * @classdesc Represents a CoordinatorFence.
                     * @constructor
                     * @param {zlink.experiment.service.v1.CoordinatorFence.$Properties=} [properties] Properties to set
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */
                    var CoordinatorFence = function (properties) {
                        if (properties)
                            for (var keys = $Object.keys(properties), i = 0; i < keys.length; ++i)
                                if (properties[keys[i]] != null && keys[i] !== "__proto__")
                                    this[keys[i]] = properties[keys[i]];
                    };

                    /**
                     * CoordinatorFence ownerId.
                     * @member {string} ownerId
                     * @memberof zlink.experiment.service.v1.CoordinatorFence
                     * @instance
                     */
                    CoordinatorFence.prototype.ownerId = "";

                    /**
                     * CoordinatorFence leaseGeneration.
                     * @member {number|Long} leaseGeneration
                     * @memberof zlink.experiment.service.v1.CoordinatorFence
                     * @instance
                     */
                    CoordinatorFence.prototype.leaseGeneration = $util.Long ? $util.Long.fromBits(0,0,true) : 0;

                    /**
                     * CoordinatorFence nodeRid.
                     * @member {Uint8Array} nodeRid
                     * @memberof zlink.experiment.service.v1.CoordinatorFence
                     * @instance
                     */
                    CoordinatorFence.prototype.nodeRid = $util.newBuffer([]);

                    /**
                     * CoordinatorFence nodeGeneration.
                     * @member {number|Long} nodeGeneration
                     * @memberof zlink.experiment.service.v1.CoordinatorFence
                     * @instance
                     */
                    CoordinatorFence.prototype.nodeGeneration = $util.Long ? $util.Long.fromBits(0,0,true) : 0;

                    /**
                     * CoordinatorFence expectedStoreVersion.
                     * @member {string} expectedStoreVersion
                     * @memberof zlink.experiment.service.v1.CoordinatorFence
                     * @instance
                     */
                    CoordinatorFence.prototype.expectedStoreVersion = "";

                    /**
                     * Creates a new CoordinatorFence instance using the specified properties.
                     * @function create
                     * @memberof zlink.experiment.service.v1.CoordinatorFence
                     * @static
                     * @param {zlink.experiment.service.v1.CoordinatorFence.$Properties=} [properties] Properties to set
                     * @returns {zlink.experiment.service.v1.CoordinatorFence} CoordinatorFence instance
                     * @type {{
                     *   (properties: zlink.experiment.service.v1.CoordinatorFence.$Shape): zlink.experiment.service.v1.CoordinatorFence & zlink.experiment.service.v1.CoordinatorFence.$Shape;
                     *   (properties?: zlink.experiment.service.v1.CoordinatorFence.$Properties): zlink.experiment.service.v1.CoordinatorFence;
                     * }}
                     */
                    CoordinatorFence.create = function(properties) {
                        return new CoordinatorFence(properties);
                    };

                    /**
                     * Encodes the specified CoordinatorFence message. Does not implicitly {@link zlink.experiment.service.v1.CoordinatorFence.verify|verify} messages.
                     * @function encode
                     * @memberof zlink.experiment.service.v1.CoordinatorFence
                     * @static
                     * @param {zlink.experiment.service.v1.CoordinatorFence.$Properties} message CoordinatorFence message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    CoordinatorFence.encode = function (message, writer, _depth) {
                        if (!writer)
                            writer = $Writer.create();
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        if (message.ownerId != null && $Object.hasOwnProperty.call(message, "ownerId") && message.ownerId !== "")
                            writer.uint32(/* id 1, wireType 2 =*/10).string(message.ownerId);
                        if (message.leaseGeneration != null && $Object.hasOwnProperty.call(message, "leaseGeneration") && (typeof message.leaseGeneration === "object" ? message.leaseGeneration.low || message.leaseGeneration.high : message.leaseGeneration !== 0))
                            writer.uint32(/* id 2, wireType 1 =*/17).fixed64(message.leaseGeneration);
                        if (message.nodeRid != null && $Object.hasOwnProperty.call(message, "nodeRid") && message.nodeRid.length)
                            writer.uint32(/* id 3, wireType 2 =*/26).bytes(message.nodeRid);
                        if (message.nodeGeneration != null && $Object.hasOwnProperty.call(message, "nodeGeneration") && (typeof message.nodeGeneration === "object" ? message.nodeGeneration.low || message.nodeGeneration.high : message.nodeGeneration !== 0))
                            writer.uint32(/* id 4, wireType 1 =*/33).fixed64(message.nodeGeneration);
                        if (message.expectedStoreVersion != null && $Object.hasOwnProperty.call(message, "expectedStoreVersion") && message.expectedStoreVersion !== "")
                            writer.uint32(/* id 5, wireType 2 =*/42).string(message.expectedStoreVersion);
                        if (message.$unknowns != null && $Object.hasOwnProperty.call(message, "$unknowns"))
                            for (var i = 0; i < message.$unknowns.length; ++i)
                                writer.raw(message.$unknowns[i]);
                        return writer;
                    };

                    /**
                     * Encodes the specified CoordinatorFence message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.CoordinatorFence.verify|verify} messages.
                     * @function encodeDelimited
                     * @memberof zlink.experiment.service.v1.CoordinatorFence
                     * @static
                     * @param {zlink.experiment.service.v1.CoordinatorFence.$Properties} message CoordinatorFence message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    CoordinatorFence.encodeDelimited = function(message, writer) {
                        return this.encode(message, (writer || $Writer.create()).fork()).ldelim();
                    };

                    /**
                     * Decodes a CoordinatorFence message from the specified reader or buffer.
                     * @function decode
                     * @memberof zlink.experiment.service.v1.CoordinatorFence
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @param {number} [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.CoordinatorFence & zlink.experiment.service.v1.CoordinatorFence.$Shape} CoordinatorFence
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    CoordinatorFence.decode = function (reader, length, _end, _depth, _target) {
                        if (!(reader instanceof $Reader))
                            reader = $Reader.create(reader);
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $Reader.recursionLimit)
                            throw $Error("max depth exceeded");
                        var end, message, value;
                        if (length === $undefined)
                            end = reader.len;
                        else {
                            end = reader.pos + length;
                            if (end > reader.len)
                                throw $RangeError("index out of range");
                            length = reader.len;
                            reader.len = end;
                        }
                        message = _target || new $root.zlink.experiment.service.v1.CoordinatorFence();
                        while (reader.pos < end) {
                            var start = reader.pos;
                            var tag = reader.tag();
                            if (tag === _end) {
                                _end = $undefined;
                                break;
                            }
                            var wireType = tag & 7;
                            switch (tag >>>= 3) {
                            case 1: {
                                    if (wireType !== 2)
                                        break;
                                    if ((value = reader.stringVerify()).length)
                                        message.ownerId = value;
                                    else
                                        delete message.ownerId;
                                    continue;
                                }
                            case 2: {
                                    if (wireType !== 1)
                                        break;
                                    if (typeof (value = reader.fixed64()) === "object" ? value.low || value.high : value !== 0)
                                        message.leaseGeneration = value;
                                    else
                                        delete message.leaseGeneration;
                                    continue;
                                }
                            case 3: {
                                    if (wireType !== 2)
                                        break;
                                    if ((value = reader.bytes()).length)
                                        message.nodeRid = value;
                                    else
                                        delete message.nodeRid;
                                    continue;
                                }
                            case 4: {
                                    if (wireType !== 1)
                                        break;
                                    if (typeof (value = reader.fixed64()) === "object" ? value.low || value.high : value !== 0)
                                        message.nodeGeneration = value;
                                    else
                                        delete message.nodeGeneration;
                                    continue;
                                }
                            case 5: {
                                    if (wireType !== 2)
                                        break;
                                    if ((value = reader.stringVerify()).length)
                                        message.expectedStoreVersion = value;
                                    else
                                        delete message.expectedStoreVersion;
                                    continue;
                                }
                            }
                            reader.skipType(wireType, _depth, tag);
                            if (!reader.discardUnknown) {
                                $util.makeProp(message, "$unknowns", false);
                                (message.$unknowns || (message.$unknowns = [])).push(reader.raw(start, reader.pos));
                            }
                        }
                        if (length !== $undefined) {
                            if (reader.pos !== end)
                                throw $RangeError("index out of range");
                            reader.len = length;
                        }
                        if (_end !== $undefined)
                            throw $Error("missing end group");
                        return message;
                    };

                    /**
                     * Decodes a CoordinatorFence message from the specified reader or buffer, length delimited.
                     * @function decodeDelimited
                     * @memberof zlink.experiment.service.v1.CoordinatorFence
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.CoordinatorFence & zlink.experiment.service.v1.CoordinatorFence.$Shape} CoordinatorFence
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    CoordinatorFence.decodeDelimited = function(reader) {
                        if (!(reader instanceof $Reader))
                            reader = new $Reader(reader);
                        return this.decode(reader, reader.size());
                    };

                    /**
                     * Verifies a CoordinatorFence message.
                     * @function verify
                     * @memberof zlink.experiment.service.v1.CoordinatorFence
                     * @static
                     * @param {Object.<string,*>} message Plain object to verify
                     * @returns {string|null} `null` if valid, otherwise the reason why it is not
                     */
                    CoordinatorFence.verify = function (message, _depth) {
                        if (typeof message !== "object" || message === null)
                            return "object expected";
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            return "max depth exceeded";
                        if (message.ownerId != null && $Object.hasOwnProperty.call(message, "ownerId"))
                            if (!$util.isString(message.ownerId))
                                return "ownerId: string expected";
                        if (message.leaseGeneration != null && $Object.hasOwnProperty.call(message, "leaseGeneration"))
                            if (!$util.isInteger(message.leaseGeneration) && !(message.leaseGeneration && $util.isInteger(message.leaseGeneration.low) && $util.isInteger(message.leaseGeneration.high)))
                                return "leaseGeneration: integer|Long expected";
                        if (message.nodeRid != null && $Object.hasOwnProperty.call(message, "nodeRid"))
                            if (!(message.nodeRid && typeof message.nodeRid.length === "number" || $util.isString(message.nodeRid)))
                                return "nodeRid: buffer expected";
                        if (message.nodeGeneration != null && $Object.hasOwnProperty.call(message, "nodeGeneration"))
                            if (!$util.isInteger(message.nodeGeneration) && !(message.nodeGeneration && $util.isInteger(message.nodeGeneration.low) && $util.isInteger(message.nodeGeneration.high)))
                                return "nodeGeneration: integer|Long expected";
                        if (message.expectedStoreVersion != null && $Object.hasOwnProperty.call(message, "expectedStoreVersion"))
                            if (!$util.isString(message.expectedStoreVersion))
                                return "expectedStoreVersion: string expected";
                        return null;
                    };

                    /**
                     * Creates a CoordinatorFence message from a plain object. Also converts values to their respective internal types.
                     * @function fromObject
                     * @memberof zlink.experiment.service.v1.CoordinatorFence
                     * @static
                     * @param {Object.<string,*>} object Plain object
                     * @returns {zlink.experiment.service.v1.CoordinatorFence} CoordinatorFence
                     */
                    CoordinatorFence.fromObject = function (object, _depth) {
                        if (object instanceof $root.zlink.experiment.service.v1.CoordinatorFence)
                            return object;
                        if (!$util.isObject(object))
                            throw $TypeError(".zlink.experiment.service.v1.CoordinatorFence: object expected");
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var message = new $root.zlink.experiment.service.v1.CoordinatorFence();
                        if (object.ownerId != null)
                            if (typeof object.ownerId !== "string" || object.ownerId.length)
                                message.ownerId = $String(object.ownerId);
                        if (object.leaseGeneration != null)
                            if (typeof object.leaseGeneration === "object" ? object.leaseGeneration.low || object.leaseGeneration.high : $Number(object.leaseGeneration) !== 0)
                                if ($util.Long)
                                    message.leaseGeneration = $util.Long.fromValue(object.leaseGeneration, true);
                                else if (typeof object.leaseGeneration === "string")
                                    message.leaseGeneration = $parseInt(object.leaseGeneration, 10);
                                else if (typeof object.leaseGeneration === "number")
                                    message.leaseGeneration = object.leaseGeneration;
                                else if (typeof object.leaseGeneration === "object")
                                    message.leaseGeneration = new $util.LongBits(object.leaseGeneration.low >>> 0, object.leaseGeneration.high >>> 0).toNumber(true);
                        if (object.nodeRid != null)
                            if (object.nodeRid.length)
                                if (typeof object.nodeRid === "string")
                                    $util.base64.decode(object.nodeRid, message.nodeRid = $util.newBuffer($util.base64.length(object.nodeRid)), 0);
                                else if (object.nodeRid.length >= 0)
                                    message.nodeRid = object.nodeRid;
                        if (object.nodeGeneration != null)
                            if (typeof object.nodeGeneration === "object" ? object.nodeGeneration.low || object.nodeGeneration.high : $Number(object.nodeGeneration) !== 0)
                                if ($util.Long)
                                    message.nodeGeneration = $util.Long.fromValue(object.nodeGeneration, true);
                                else if (typeof object.nodeGeneration === "string")
                                    message.nodeGeneration = $parseInt(object.nodeGeneration, 10);
                                else if (typeof object.nodeGeneration === "number")
                                    message.nodeGeneration = object.nodeGeneration;
                                else if (typeof object.nodeGeneration === "object")
                                    message.nodeGeneration = new $util.LongBits(object.nodeGeneration.low >>> 0, object.nodeGeneration.high >>> 0).toNumber(true);
                        if (object.expectedStoreVersion != null)
                            if (typeof object.expectedStoreVersion !== "string" || object.expectedStoreVersion.length)
                                message.expectedStoreVersion = $String(object.expectedStoreVersion);
                        return message;
                    };

                    /**
                     * Creates a plain object from a CoordinatorFence message. Also converts values to other types if specified.
                     * @function toObject
                     * @memberof zlink.experiment.service.v1.CoordinatorFence
                     * @static
                     * @param {zlink.experiment.service.v1.CoordinatorFence} message CoordinatorFence
                     * @param {$protobuf.IConversionOptions} [options] Conversion options
                     * @returns {Object.<string,*>} Plain object
                     */
                    CoordinatorFence.toObject = function (message, options, _depth) {
                        if (!options)
                            options = {};
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var object = {};
                        if (options.defaults) {
                            object.ownerId = "";
                            if ($util.Long) {
                                var long = new $util.Long(0, 0, true);
                                object.leaseGeneration = options.longs === $String ? long.toString() : options.longs === $Number ? long.toNumber() : typeof $BigInt !== "undefined" && options.longs === $BigInt ? long.toBigInt() : long;
                            } else
                                object.leaseGeneration = options.longs === $String ? "0" : typeof $BigInt !== "undefined" && options.longs === $BigInt ? $BigInt("0") : 0;
                            if (options.bytes === $String)
                                object.nodeRid = "";
                            else {
                                object.nodeRid = [];
                                if (options.bytes !== $Array)
                                    object.nodeRid = $util.newBuffer(object.nodeRid);
                            }
                            if ($util.Long) {
                                var long = new $util.Long(0, 0, true);
                                object.nodeGeneration = options.longs === $String ? long.toString() : options.longs === $Number ? long.toNumber() : typeof $BigInt !== "undefined" && options.longs === $BigInt ? long.toBigInt() : long;
                            } else
                                object.nodeGeneration = options.longs === $String ? "0" : typeof $BigInt !== "undefined" && options.longs === $BigInt ? $BigInt("0") : 0;
                            object.expectedStoreVersion = "";
                        }
                        if (message.ownerId != null && $Object.hasOwnProperty.call(message, "ownerId"))
                            object.ownerId = message.ownerId;
                        if (message.leaseGeneration != null && $Object.hasOwnProperty.call(message, "leaseGeneration"))
                            if (typeof $BigInt !== "undefined" && options.longs === $BigInt)
                                object.leaseGeneration = typeof message.leaseGeneration === "number" ? $BigInt(message.leaseGeneration) : $util.Long.fromBits(message.leaseGeneration.low >>> 0, message.leaseGeneration.high >>> 0, true).toBigInt();
                            else if (typeof message.leaseGeneration === "number")
                                object.leaseGeneration = options.longs === $String ? $String(message.leaseGeneration) : message.leaseGeneration;
                            else
                                object.leaseGeneration = options.longs === $String ? $util.Long.prototype.toString.call(message.leaseGeneration) : options.longs === $Number ? new $util.LongBits(message.leaseGeneration.low >>> 0, message.leaseGeneration.high >>> 0).toNumber(true) : message.leaseGeneration;
                        if (message.nodeRid != null && $Object.hasOwnProperty.call(message, "nodeRid"))
                            object.nodeRid = options.bytes === $String ? $util.base64.encode(message.nodeRid, 0, message.nodeRid.length) : options.bytes === $Array ? $Array.prototype.slice.call(message.nodeRid) : message.nodeRid;
                        if (message.nodeGeneration != null && $Object.hasOwnProperty.call(message, "nodeGeneration"))
                            if (typeof $BigInt !== "undefined" && options.longs === $BigInt)
                                object.nodeGeneration = typeof message.nodeGeneration === "number" ? $BigInt(message.nodeGeneration) : $util.Long.fromBits(message.nodeGeneration.low >>> 0, message.nodeGeneration.high >>> 0, true).toBigInt();
                            else if (typeof message.nodeGeneration === "number")
                                object.nodeGeneration = options.longs === $String ? $String(message.nodeGeneration) : message.nodeGeneration;
                            else
                                object.nodeGeneration = options.longs === $String ? $util.Long.prototype.toString.call(message.nodeGeneration) : options.longs === $Number ? new $util.LongBits(message.nodeGeneration.low >>> 0, message.nodeGeneration.high >>> 0).toNumber(true) : message.nodeGeneration;
                        if (message.expectedStoreVersion != null && $Object.hasOwnProperty.call(message, "expectedStoreVersion"))
                            object.expectedStoreVersion = message.expectedStoreVersion;
                        return object;
                    };

                    /**
                     * Converts this CoordinatorFence to JSON.
                     * @function toJSON
                     * @memberof zlink.experiment.service.v1.CoordinatorFence
                     * @instance
                     * @returns {Object.<string,*>} JSON object
                     */
                    CoordinatorFence.prototype.toJSON = function() {
                        return CoordinatorFence.toObject(this, $protobuf.util.toJSONOptions);
                    };

                    /**
                     * Gets the type url for CoordinatorFence
                     * @function getTypeUrl
                     * @memberof zlink.experiment.service.v1.CoordinatorFence
                     * @static
                     * @param {string} [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns {string} The type url
                     */
                    CoordinatorFence.getTypeUrl = function(prefix) {
                        if (prefix === $undefined)
                            prefix = "type.googleapis.com";
                        return prefix + "/zlink.experiment.service.v1.CoordinatorFence";
                    };

                    return CoordinatorFence;
                })();

                v1.TargetFence = (function() {

                    /**
                     * Properties of a TargetFence.
                     * @typedef {Object} zlink.experiment.service.v1.TargetFence.$Properties
                     * @property {Uint8Array|null} [nodeRid] TargetFence nodeRid
                     * @property {number|Long|null} [nodeGeneration] TargetFence nodeGeneration
                     * @property {string|null} [ownerId] TargetFence ownerId
                     * @property {number|Long|null} [ownerLeaseGeneration] TargetFence ownerLeaseGeneration
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */

                    /**
                     * Properties of a TargetFence.
                     * @memberof zlink.experiment.service.v1
                     * @interface ITargetFence
                     * @augments zlink.experiment.service.v1.TargetFence.$Properties
                     * @deprecated Use zlink.experiment.service.v1.TargetFence.$Properties instead.
                     */

                    /**
                     * Shape of a TargetFence.
                     * @typedef {zlink.experiment.service.v1.TargetFence.$Properties} zlink.experiment.service.v1.TargetFence.$Shape
                     */

                    /**
                     * Constructs a new TargetFence.
                     * @memberof zlink.experiment.service.v1
                     * @classdesc Represents a TargetFence.
                     * @constructor
                     * @param {zlink.experiment.service.v1.TargetFence.$Properties=} [properties] Properties to set
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */
                    var TargetFence = function (properties) {
                        if (properties)
                            for (var keys = $Object.keys(properties), i = 0; i < keys.length; ++i)
                                if (properties[keys[i]] != null && keys[i] !== "__proto__")
                                    this[keys[i]] = properties[keys[i]];
                    };

                    /**
                     * TargetFence nodeRid.
                     * @member {Uint8Array} nodeRid
                     * @memberof zlink.experiment.service.v1.TargetFence
                     * @instance
                     */
                    TargetFence.prototype.nodeRid = $util.newBuffer([]);

                    /**
                     * TargetFence nodeGeneration.
                     * @member {number|Long} nodeGeneration
                     * @memberof zlink.experiment.service.v1.TargetFence
                     * @instance
                     */
                    TargetFence.prototype.nodeGeneration = $util.Long ? $util.Long.fromBits(0,0,true) : 0;

                    /**
                     * TargetFence ownerId.
                     * @member {string} ownerId
                     * @memberof zlink.experiment.service.v1.TargetFence
                     * @instance
                     */
                    TargetFence.prototype.ownerId = "";

                    /**
                     * TargetFence ownerLeaseGeneration.
                     * @member {number|Long} ownerLeaseGeneration
                     * @memberof zlink.experiment.service.v1.TargetFence
                     * @instance
                     */
                    TargetFence.prototype.ownerLeaseGeneration = $util.Long ? $util.Long.fromBits(0,0,true) : 0;

                    /**
                     * Creates a new TargetFence instance using the specified properties.
                     * @function create
                     * @memberof zlink.experiment.service.v1.TargetFence
                     * @static
                     * @param {zlink.experiment.service.v1.TargetFence.$Properties=} [properties] Properties to set
                     * @returns {zlink.experiment.service.v1.TargetFence} TargetFence instance
                     * @type {{
                     *   (properties: zlink.experiment.service.v1.TargetFence.$Shape): zlink.experiment.service.v1.TargetFence & zlink.experiment.service.v1.TargetFence.$Shape;
                     *   (properties?: zlink.experiment.service.v1.TargetFence.$Properties): zlink.experiment.service.v1.TargetFence;
                     * }}
                     */
                    TargetFence.create = function(properties) {
                        return new TargetFence(properties);
                    };

                    /**
                     * Encodes the specified TargetFence message. Does not implicitly {@link zlink.experiment.service.v1.TargetFence.verify|verify} messages.
                     * @function encode
                     * @memberof zlink.experiment.service.v1.TargetFence
                     * @static
                     * @param {zlink.experiment.service.v1.TargetFence.$Properties} message TargetFence message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    TargetFence.encode = function (message, writer, _depth) {
                        if (!writer)
                            writer = $Writer.create();
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        if (message.nodeRid != null && $Object.hasOwnProperty.call(message, "nodeRid") && message.nodeRid.length)
                            writer.uint32(/* id 1, wireType 2 =*/10).bytes(message.nodeRid);
                        if (message.nodeGeneration != null && $Object.hasOwnProperty.call(message, "nodeGeneration") && (typeof message.nodeGeneration === "object" ? message.nodeGeneration.low || message.nodeGeneration.high : message.nodeGeneration !== 0))
                            writer.uint32(/* id 2, wireType 1 =*/17).fixed64(message.nodeGeneration);
                        if (message.ownerId != null && $Object.hasOwnProperty.call(message, "ownerId") && message.ownerId !== "")
                            writer.uint32(/* id 3, wireType 2 =*/26).string(message.ownerId);
                        if (message.ownerLeaseGeneration != null && $Object.hasOwnProperty.call(message, "ownerLeaseGeneration") && (typeof message.ownerLeaseGeneration === "object" ? message.ownerLeaseGeneration.low || message.ownerLeaseGeneration.high : message.ownerLeaseGeneration !== 0))
                            writer.uint32(/* id 4, wireType 1 =*/33).fixed64(message.ownerLeaseGeneration);
                        if (message.$unknowns != null && $Object.hasOwnProperty.call(message, "$unknowns"))
                            for (var i = 0; i < message.$unknowns.length; ++i)
                                writer.raw(message.$unknowns[i]);
                        return writer;
                    };

                    /**
                     * Encodes the specified TargetFence message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.TargetFence.verify|verify} messages.
                     * @function encodeDelimited
                     * @memberof zlink.experiment.service.v1.TargetFence
                     * @static
                     * @param {zlink.experiment.service.v1.TargetFence.$Properties} message TargetFence message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    TargetFence.encodeDelimited = function(message, writer) {
                        return this.encode(message, (writer || $Writer.create()).fork()).ldelim();
                    };

                    /**
                     * Decodes a TargetFence message from the specified reader or buffer.
                     * @function decode
                     * @memberof zlink.experiment.service.v1.TargetFence
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @param {number} [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.TargetFence & zlink.experiment.service.v1.TargetFence.$Shape} TargetFence
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    TargetFence.decode = function (reader, length, _end, _depth, _target) {
                        if (!(reader instanceof $Reader))
                            reader = $Reader.create(reader);
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $Reader.recursionLimit)
                            throw $Error("max depth exceeded");
                        var end, message, value;
                        if (length === $undefined)
                            end = reader.len;
                        else {
                            end = reader.pos + length;
                            if (end > reader.len)
                                throw $RangeError("index out of range");
                            length = reader.len;
                            reader.len = end;
                        }
                        message = _target || new $root.zlink.experiment.service.v1.TargetFence();
                        while (reader.pos < end) {
                            var start = reader.pos;
                            var tag = reader.tag();
                            if (tag === _end) {
                                _end = $undefined;
                                break;
                            }
                            var wireType = tag & 7;
                            switch (tag >>>= 3) {
                            case 1: {
                                    if (wireType !== 2)
                                        break;
                                    if ((value = reader.bytes()).length)
                                        message.nodeRid = value;
                                    else
                                        delete message.nodeRid;
                                    continue;
                                }
                            case 2: {
                                    if (wireType !== 1)
                                        break;
                                    if (typeof (value = reader.fixed64()) === "object" ? value.low || value.high : value !== 0)
                                        message.nodeGeneration = value;
                                    else
                                        delete message.nodeGeneration;
                                    continue;
                                }
                            case 3: {
                                    if (wireType !== 2)
                                        break;
                                    if ((value = reader.stringVerify()).length)
                                        message.ownerId = value;
                                    else
                                        delete message.ownerId;
                                    continue;
                                }
                            case 4: {
                                    if (wireType !== 1)
                                        break;
                                    if (typeof (value = reader.fixed64()) === "object" ? value.low || value.high : value !== 0)
                                        message.ownerLeaseGeneration = value;
                                    else
                                        delete message.ownerLeaseGeneration;
                                    continue;
                                }
                            }
                            reader.skipType(wireType, _depth, tag);
                            if (!reader.discardUnknown) {
                                $util.makeProp(message, "$unknowns", false);
                                (message.$unknowns || (message.$unknowns = [])).push(reader.raw(start, reader.pos));
                            }
                        }
                        if (length !== $undefined) {
                            if (reader.pos !== end)
                                throw $RangeError("index out of range");
                            reader.len = length;
                        }
                        if (_end !== $undefined)
                            throw $Error("missing end group");
                        return message;
                    };

                    /**
                     * Decodes a TargetFence message from the specified reader or buffer, length delimited.
                     * @function decodeDelimited
                     * @memberof zlink.experiment.service.v1.TargetFence
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.TargetFence & zlink.experiment.service.v1.TargetFence.$Shape} TargetFence
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    TargetFence.decodeDelimited = function(reader) {
                        if (!(reader instanceof $Reader))
                            reader = new $Reader(reader);
                        return this.decode(reader, reader.size());
                    };

                    /**
                     * Verifies a TargetFence message.
                     * @function verify
                     * @memberof zlink.experiment.service.v1.TargetFence
                     * @static
                     * @param {Object.<string,*>} message Plain object to verify
                     * @returns {string|null} `null` if valid, otherwise the reason why it is not
                     */
                    TargetFence.verify = function (message, _depth) {
                        if (typeof message !== "object" || message === null)
                            return "object expected";
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            return "max depth exceeded";
                        if (message.nodeRid != null && $Object.hasOwnProperty.call(message, "nodeRid"))
                            if (!(message.nodeRid && typeof message.nodeRid.length === "number" || $util.isString(message.nodeRid)))
                                return "nodeRid: buffer expected";
                        if (message.nodeGeneration != null && $Object.hasOwnProperty.call(message, "nodeGeneration"))
                            if (!$util.isInteger(message.nodeGeneration) && !(message.nodeGeneration && $util.isInteger(message.nodeGeneration.low) && $util.isInteger(message.nodeGeneration.high)))
                                return "nodeGeneration: integer|Long expected";
                        if (message.ownerId != null && $Object.hasOwnProperty.call(message, "ownerId"))
                            if (!$util.isString(message.ownerId))
                                return "ownerId: string expected";
                        if (message.ownerLeaseGeneration != null && $Object.hasOwnProperty.call(message, "ownerLeaseGeneration"))
                            if (!$util.isInteger(message.ownerLeaseGeneration) && !(message.ownerLeaseGeneration && $util.isInteger(message.ownerLeaseGeneration.low) && $util.isInteger(message.ownerLeaseGeneration.high)))
                                return "ownerLeaseGeneration: integer|Long expected";
                        return null;
                    };

                    /**
                     * Creates a TargetFence message from a plain object. Also converts values to their respective internal types.
                     * @function fromObject
                     * @memberof zlink.experiment.service.v1.TargetFence
                     * @static
                     * @param {Object.<string,*>} object Plain object
                     * @returns {zlink.experiment.service.v1.TargetFence} TargetFence
                     */
                    TargetFence.fromObject = function (object, _depth) {
                        if (object instanceof $root.zlink.experiment.service.v1.TargetFence)
                            return object;
                        if (!$util.isObject(object))
                            throw $TypeError(".zlink.experiment.service.v1.TargetFence: object expected");
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var message = new $root.zlink.experiment.service.v1.TargetFence();
                        if (object.nodeRid != null)
                            if (object.nodeRid.length)
                                if (typeof object.nodeRid === "string")
                                    $util.base64.decode(object.nodeRid, message.nodeRid = $util.newBuffer($util.base64.length(object.nodeRid)), 0);
                                else if (object.nodeRid.length >= 0)
                                    message.nodeRid = object.nodeRid;
                        if (object.nodeGeneration != null)
                            if (typeof object.nodeGeneration === "object" ? object.nodeGeneration.low || object.nodeGeneration.high : $Number(object.nodeGeneration) !== 0)
                                if ($util.Long)
                                    message.nodeGeneration = $util.Long.fromValue(object.nodeGeneration, true);
                                else if (typeof object.nodeGeneration === "string")
                                    message.nodeGeneration = $parseInt(object.nodeGeneration, 10);
                                else if (typeof object.nodeGeneration === "number")
                                    message.nodeGeneration = object.nodeGeneration;
                                else if (typeof object.nodeGeneration === "object")
                                    message.nodeGeneration = new $util.LongBits(object.nodeGeneration.low >>> 0, object.nodeGeneration.high >>> 0).toNumber(true);
                        if (object.ownerId != null)
                            if (typeof object.ownerId !== "string" || object.ownerId.length)
                                message.ownerId = $String(object.ownerId);
                        if (object.ownerLeaseGeneration != null)
                            if (typeof object.ownerLeaseGeneration === "object" ? object.ownerLeaseGeneration.low || object.ownerLeaseGeneration.high : $Number(object.ownerLeaseGeneration) !== 0)
                                if ($util.Long)
                                    message.ownerLeaseGeneration = $util.Long.fromValue(object.ownerLeaseGeneration, true);
                                else if (typeof object.ownerLeaseGeneration === "string")
                                    message.ownerLeaseGeneration = $parseInt(object.ownerLeaseGeneration, 10);
                                else if (typeof object.ownerLeaseGeneration === "number")
                                    message.ownerLeaseGeneration = object.ownerLeaseGeneration;
                                else if (typeof object.ownerLeaseGeneration === "object")
                                    message.ownerLeaseGeneration = new $util.LongBits(object.ownerLeaseGeneration.low >>> 0, object.ownerLeaseGeneration.high >>> 0).toNumber(true);
                        return message;
                    };

                    /**
                     * Creates a plain object from a TargetFence message. Also converts values to other types if specified.
                     * @function toObject
                     * @memberof zlink.experiment.service.v1.TargetFence
                     * @static
                     * @param {zlink.experiment.service.v1.TargetFence} message TargetFence
                     * @param {$protobuf.IConversionOptions} [options] Conversion options
                     * @returns {Object.<string,*>} Plain object
                     */
                    TargetFence.toObject = function (message, options, _depth) {
                        if (!options)
                            options = {};
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var object = {};
                        if (options.defaults) {
                            if (options.bytes === $String)
                                object.nodeRid = "";
                            else {
                                object.nodeRid = [];
                                if (options.bytes !== $Array)
                                    object.nodeRid = $util.newBuffer(object.nodeRid);
                            }
                            if ($util.Long) {
                                var long = new $util.Long(0, 0, true);
                                object.nodeGeneration = options.longs === $String ? long.toString() : options.longs === $Number ? long.toNumber() : typeof $BigInt !== "undefined" && options.longs === $BigInt ? long.toBigInt() : long;
                            } else
                                object.nodeGeneration = options.longs === $String ? "0" : typeof $BigInt !== "undefined" && options.longs === $BigInt ? $BigInt("0") : 0;
                            object.ownerId = "";
                            if ($util.Long) {
                                var long = new $util.Long(0, 0, true);
                                object.ownerLeaseGeneration = options.longs === $String ? long.toString() : options.longs === $Number ? long.toNumber() : typeof $BigInt !== "undefined" && options.longs === $BigInt ? long.toBigInt() : long;
                            } else
                                object.ownerLeaseGeneration = options.longs === $String ? "0" : typeof $BigInt !== "undefined" && options.longs === $BigInt ? $BigInt("0") : 0;
                        }
                        if (message.nodeRid != null && $Object.hasOwnProperty.call(message, "nodeRid"))
                            object.nodeRid = options.bytes === $String ? $util.base64.encode(message.nodeRid, 0, message.nodeRid.length) : options.bytes === $Array ? $Array.prototype.slice.call(message.nodeRid) : message.nodeRid;
                        if (message.nodeGeneration != null && $Object.hasOwnProperty.call(message, "nodeGeneration"))
                            if (typeof $BigInt !== "undefined" && options.longs === $BigInt)
                                object.nodeGeneration = typeof message.nodeGeneration === "number" ? $BigInt(message.nodeGeneration) : $util.Long.fromBits(message.nodeGeneration.low >>> 0, message.nodeGeneration.high >>> 0, true).toBigInt();
                            else if (typeof message.nodeGeneration === "number")
                                object.nodeGeneration = options.longs === $String ? $String(message.nodeGeneration) : message.nodeGeneration;
                            else
                                object.nodeGeneration = options.longs === $String ? $util.Long.prototype.toString.call(message.nodeGeneration) : options.longs === $Number ? new $util.LongBits(message.nodeGeneration.low >>> 0, message.nodeGeneration.high >>> 0).toNumber(true) : message.nodeGeneration;
                        if (message.ownerId != null && $Object.hasOwnProperty.call(message, "ownerId"))
                            object.ownerId = message.ownerId;
                        if (message.ownerLeaseGeneration != null && $Object.hasOwnProperty.call(message, "ownerLeaseGeneration"))
                            if (typeof $BigInt !== "undefined" && options.longs === $BigInt)
                                object.ownerLeaseGeneration = typeof message.ownerLeaseGeneration === "number" ? $BigInt(message.ownerLeaseGeneration) : $util.Long.fromBits(message.ownerLeaseGeneration.low >>> 0, message.ownerLeaseGeneration.high >>> 0, true).toBigInt();
                            else if (typeof message.ownerLeaseGeneration === "number")
                                object.ownerLeaseGeneration = options.longs === $String ? $String(message.ownerLeaseGeneration) : message.ownerLeaseGeneration;
                            else
                                object.ownerLeaseGeneration = options.longs === $String ? $util.Long.prototype.toString.call(message.ownerLeaseGeneration) : options.longs === $Number ? new $util.LongBits(message.ownerLeaseGeneration.low >>> 0, message.ownerLeaseGeneration.high >>> 0).toNumber(true) : message.ownerLeaseGeneration;
                        return object;
                    };

                    /**
                     * Converts this TargetFence to JSON.
                     * @function toJSON
                     * @memberof zlink.experiment.service.v1.TargetFence
                     * @instance
                     * @returns {Object.<string,*>} JSON object
                     */
                    TargetFence.prototype.toJSON = function() {
                        return TargetFence.toObject(this, $protobuf.util.toJSONOptions);
                    };

                    /**
                     * Gets the type url for TargetFence
                     * @function getTypeUrl
                     * @memberof zlink.experiment.service.v1.TargetFence
                     * @static
                     * @param {string} [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns {string} The type url
                     */
                    TargetFence.getTypeUrl = function(prefix) {
                        if (prefix === $undefined)
                            prefix = "type.googleapis.com";
                        return prefix + "/zlink.experiment.service.v1.TargetFence";
                    };

                    return TargetFence;
                })();

                v1.OwnedObject = (function() {

                    /**
                     * Properties of an OwnedObject.
                     * @typedef {Object} zlink.experiment.service.v1.OwnedObject.$Properties
                     * @property {string|null} [id] OwnedObject id
                     * @property {number|Long|null} [objectGeneration] OwnedObject objectGeneration
                     * @property {number|Long|null} [expectedAuthorityOwnerGeneration] OwnedObject expectedAuthorityOwnerGeneration
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */

                    /**
                     * Properties of an OwnedObject.
                     * @memberof zlink.experiment.service.v1
                     * @interface IOwnedObject
                     * @augments zlink.experiment.service.v1.OwnedObject.$Properties
                     * @deprecated Use zlink.experiment.service.v1.OwnedObject.$Properties instead.
                     */

                    /**
                     * Shape of an OwnedObject.
                     * @typedef {zlink.experiment.service.v1.OwnedObject.$Properties} zlink.experiment.service.v1.OwnedObject.$Shape
                     */

                    /**
                     * Constructs a new OwnedObject.
                     * @memberof zlink.experiment.service.v1
                     * @classdesc Represents an OwnedObject.
                     * @constructor
                     * @param {zlink.experiment.service.v1.OwnedObject.$Properties=} [properties] Properties to set
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */
                    var OwnedObject = function (properties) {
                        if (properties)
                            for (var keys = $Object.keys(properties), i = 0; i < keys.length; ++i)
                                if (properties[keys[i]] != null && keys[i] !== "__proto__")
                                    this[keys[i]] = properties[keys[i]];
                    };

                    /**
                     * OwnedObject id.
                     * @member {string} id
                     * @memberof zlink.experiment.service.v1.OwnedObject
                     * @instance
                     */
                    OwnedObject.prototype.id = "";

                    /**
                     * OwnedObject objectGeneration.
                     * @member {number|Long} objectGeneration
                     * @memberof zlink.experiment.service.v1.OwnedObject
                     * @instance
                     */
                    OwnedObject.prototype.objectGeneration = $util.Long ? $util.Long.fromBits(0,0,true) : 0;

                    /**
                     * OwnedObject expectedAuthorityOwnerGeneration.
                     * @member {number|Long} expectedAuthorityOwnerGeneration
                     * @memberof zlink.experiment.service.v1.OwnedObject
                     * @instance
                     */
                    OwnedObject.prototype.expectedAuthorityOwnerGeneration = $util.Long ? $util.Long.fromBits(0,0,true) : 0;

                    /**
                     * Creates a new OwnedObject instance using the specified properties.
                     * @function create
                     * @memberof zlink.experiment.service.v1.OwnedObject
                     * @static
                     * @param {zlink.experiment.service.v1.OwnedObject.$Properties=} [properties] Properties to set
                     * @returns {zlink.experiment.service.v1.OwnedObject} OwnedObject instance
                     * @type {{
                     *   (properties: zlink.experiment.service.v1.OwnedObject.$Shape): zlink.experiment.service.v1.OwnedObject & zlink.experiment.service.v1.OwnedObject.$Shape;
                     *   (properties?: zlink.experiment.service.v1.OwnedObject.$Properties): zlink.experiment.service.v1.OwnedObject;
                     * }}
                     */
                    OwnedObject.create = function(properties) {
                        return new OwnedObject(properties);
                    };

                    /**
                     * Encodes the specified OwnedObject message. Does not implicitly {@link zlink.experiment.service.v1.OwnedObject.verify|verify} messages.
                     * @function encode
                     * @memberof zlink.experiment.service.v1.OwnedObject
                     * @static
                     * @param {zlink.experiment.service.v1.OwnedObject.$Properties} message OwnedObject message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    OwnedObject.encode = function (message, writer, _depth) {
                        if (!writer)
                            writer = $Writer.create();
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        if (message.id != null && $Object.hasOwnProperty.call(message, "id") && message.id !== "")
                            writer.uint32(/* id 1, wireType 2 =*/10).string(message.id);
                        if (message.objectGeneration != null && $Object.hasOwnProperty.call(message, "objectGeneration") && (typeof message.objectGeneration === "object" ? message.objectGeneration.low || message.objectGeneration.high : message.objectGeneration !== 0))
                            writer.uint32(/* id 2, wireType 1 =*/17).fixed64(message.objectGeneration);
                        if (message.expectedAuthorityOwnerGeneration != null && $Object.hasOwnProperty.call(message, "expectedAuthorityOwnerGeneration") && (typeof message.expectedAuthorityOwnerGeneration === "object" ? message.expectedAuthorityOwnerGeneration.low || message.expectedAuthorityOwnerGeneration.high : message.expectedAuthorityOwnerGeneration !== 0))
                            writer.uint32(/* id 3, wireType 1 =*/25).fixed64(message.expectedAuthorityOwnerGeneration);
                        if (message.$unknowns != null && $Object.hasOwnProperty.call(message, "$unknowns"))
                            for (var i = 0; i < message.$unknowns.length; ++i)
                                writer.raw(message.$unknowns[i]);
                        return writer;
                    };

                    /**
                     * Encodes the specified OwnedObject message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.OwnedObject.verify|verify} messages.
                     * @function encodeDelimited
                     * @memberof zlink.experiment.service.v1.OwnedObject
                     * @static
                     * @param {zlink.experiment.service.v1.OwnedObject.$Properties} message OwnedObject message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    OwnedObject.encodeDelimited = function(message, writer) {
                        return this.encode(message, (writer || $Writer.create()).fork()).ldelim();
                    };

                    /**
                     * Decodes an OwnedObject message from the specified reader or buffer.
                     * @function decode
                     * @memberof zlink.experiment.service.v1.OwnedObject
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @param {number} [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.OwnedObject & zlink.experiment.service.v1.OwnedObject.$Shape} OwnedObject
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    OwnedObject.decode = function (reader, length, _end, _depth, _target) {
                        if (!(reader instanceof $Reader))
                            reader = $Reader.create(reader);
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $Reader.recursionLimit)
                            throw $Error("max depth exceeded");
                        var end, message, value;
                        if (length === $undefined)
                            end = reader.len;
                        else {
                            end = reader.pos + length;
                            if (end > reader.len)
                                throw $RangeError("index out of range");
                            length = reader.len;
                            reader.len = end;
                        }
                        message = _target || new $root.zlink.experiment.service.v1.OwnedObject();
                        while (reader.pos < end) {
                            var start = reader.pos;
                            var tag = reader.tag();
                            if (tag === _end) {
                                _end = $undefined;
                                break;
                            }
                            var wireType = tag & 7;
                            switch (tag >>>= 3) {
                            case 1: {
                                    if (wireType !== 2)
                                        break;
                                    if ((value = reader.stringVerify()).length)
                                        message.id = value;
                                    else
                                        delete message.id;
                                    continue;
                                }
                            case 2: {
                                    if (wireType !== 1)
                                        break;
                                    if (typeof (value = reader.fixed64()) === "object" ? value.low || value.high : value !== 0)
                                        message.objectGeneration = value;
                                    else
                                        delete message.objectGeneration;
                                    continue;
                                }
                            case 3: {
                                    if (wireType !== 1)
                                        break;
                                    if (typeof (value = reader.fixed64()) === "object" ? value.low || value.high : value !== 0)
                                        message.expectedAuthorityOwnerGeneration = value;
                                    else
                                        delete message.expectedAuthorityOwnerGeneration;
                                    continue;
                                }
                            }
                            reader.skipType(wireType, _depth, tag);
                            if (!reader.discardUnknown) {
                                $util.makeProp(message, "$unknowns", false);
                                (message.$unknowns || (message.$unknowns = [])).push(reader.raw(start, reader.pos));
                            }
                        }
                        if (length !== $undefined) {
                            if (reader.pos !== end)
                                throw $RangeError("index out of range");
                            reader.len = length;
                        }
                        if (_end !== $undefined)
                            throw $Error("missing end group");
                        return message;
                    };

                    /**
                     * Decodes an OwnedObject message from the specified reader or buffer, length delimited.
                     * @function decodeDelimited
                     * @memberof zlink.experiment.service.v1.OwnedObject
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.OwnedObject & zlink.experiment.service.v1.OwnedObject.$Shape} OwnedObject
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    OwnedObject.decodeDelimited = function(reader) {
                        if (!(reader instanceof $Reader))
                            reader = new $Reader(reader);
                        return this.decode(reader, reader.size());
                    };

                    /**
                     * Verifies an OwnedObject message.
                     * @function verify
                     * @memberof zlink.experiment.service.v1.OwnedObject
                     * @static
                     * @param {Object.<string,*>} message Plain object to verify
                     * @returns {string|null} `null` if valid, otherwise the reason why it is not
                     */
                    OwnedObject.verify = function (message, _depth) {
                        if (typeof message !== "object" || message === null)
                            return "object expected";
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            return "max depth exceeded";
                        if (message.id != null && $Object.hasOwnProperty.call(message, "id"))
                            if (!$util.isString(message.id))
                                return "id: string expected";
                        if (message.objectGeneration != null && $Object.hasOwnProperty.call(message, "objectGeneration"))
                            if (!$util.isInteger(message.objectGeneration) && !(message.objectGeneration && $util.isInteger(message.objectGeneration.low) && $util.isInteger(message.objectGeneration.high)))
                                return "objectGeneration: integer|Long expected";
                        if (message.expectedAuthorityOwnerGeneration != null && $Object.hasOwnProperty.call(message, "expectedAuthorityOwnerGeneration"))
                            if (!$util.isInteger(message.expectedAuthorityOwnerGeneration) && !(message.expectedAuthorityOwnerGeneration && $util.isInteger(message.expectedAuthorityOwnerGeneration.low) && $util.isInteger(message.expectedAuthorityOwnerGeneration.high)))
                                return "expectedAuthorityOwnerGeneration: integer|Long expected";
                        return null;
                    };

                    /**
                     * Creates an OwnedObject message from a plain object. Also converts values to their respective internal types.
                     * @function fromObject
                     * @memberof zlink.experiment.service.v1.OwnedObject
                     * @static
                     * @param {Object.<string,*>} object Plain object
                     * @returns {zlink.experiment.service.v1.OwnedObject} OwnedObject
                     */
                    OwnedObject.fromObject = function (object, _depth) {
                        if (object instanceof $root.zlink.experiment.service.v1.OwnedObject)
                            return object;
                        if (!$util.isObject(object))
                            throw $TypeError(".zlink.experiment.service.v1.OwnedObject: object expected");
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var message = new $root.zlink.experiment.service.v1.OwnedObject();
                        if (object.id != null)
                            if (typeof object.id !== "string" || object.id.length)
                                message.id = $String(object.id);
                        if (object.objectGeneration != null)
                            if (typeof object.objectGeneration === "object" ? object.objectGeneration.low || object.objectGeneration.high : $Number(object.objectGeneration) !== 0)
                                if ($util.Long)
                                    message.objectGeneration = $util.Long.fromValue(object.objectGeneration, true);
                                else if (typeof object.objectGeneration === "string")
                                    message.objectGeneration = $parseInt(object.objectGeneration, 10);
                                else if (typeof object.objectGeneration === "number")
                                    message.objectGeneration = object.objectGeneration;
                                else if (typeof object.objectGeneration === "object")
                                    message.objectGeneration = new $util.LongBits(object.objectGeneration.low >>> 0, object.objectGeneration.high >>> 0).toNumber(true);
                        if (object.expectedAuthorityOwnerGeneration != null)
                            if (typeof object.expectedAuthorityOwnerGeneration === "object" ? object.expectedAuthorityOwnerGeneration.low || object.expectedAuthorityOwnerGeneration.high : $Number(object.expectedAuthorityOwnerGeneration) !== 0)
                                if ($util.Long)
                                    message.expectedAuthorityOwnerGeneration = $util.Long.fromValue(object.expectedAuthorityOwnerGeneration, true);
                                else if (typeof object.expectedAuthorityOwnerGeneration === "string")
                                    message.expectedAuthorityOwnerGeneration = $parseInt(object.expectedAuthorityOwnerGeneration, 10);
                                else if (typeof object.expectedAuthorityOwnerGeneration === "number")
                                    message.expectedAuthorityOwnerGeneration = object.expectedAuthorityOwnerGeneration;
                                else if (typeof object.expectedAuthorityOwnerGeneration === "object")
                                    message.expectedAuthorityOwnerGeneration = new $util.LongBits(object.expectedAuthorityOwnerGeneration.low >>> 0, object.expectedAuthorityOwnerGeneration.high >>> 0).toNumber(true);
                        return message;
                    };

                    /**
                     * Creates a plain object from an OwnedObject message. Also converts values to other types if specified.
                     * @function toObject
                     * @memberof zlink.experiment.service.v1.OwnedObject
                     * @static
                     * @param {zlink.experiment.service.v1.OwnedObject} message OwnedObject
                     * @param {$protobuf.IConversionOptions} [options] Conversion options
                     * @returns {Object.<string,*>} Plain object
                     */
                    OwnedObject.toObject = function (message, options, _depth) {
                        if (!options)
                            options = {};
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var object = {};
                        if (options.defaults) {
                            object.id = "";
                            if ($util.Long) {
                                var long = new $util.Long(0, 0, true);
                                object.objectGeneration = options.longs === $String ? long.toString() : options.longs === $Number ? long.toNumber() : typeof $BigInt !== "undefined" && options.longs === $BigInt ? long.toBigInt() : long;
                            } else
                                object.objectGeneration = options.longs === $String ? "0" : typeof $BigInt !== "undefined" && options.longs === $BigInt ? $BigInt("0") : 0;
                            if ($util.Long) {
                                var long = new $util.Long(0, 0, true);
                                object.expectedAuthorityOwnerGeneration = options.longs === $String ? long.toString() : options.longs === $Number ? long.toNumber() : typeof $BigInt !== "undefined" && options.longs === $BigInt ? long.toBigInt() : long;
                            } else
                                object.expectedAuthorityOwnerGeneration = options.longs === $String ? "0" : typeof $BigInt !== "undefined" && options.longs === $BigInt ? $BigInt("0") : 0;
                        }
                        if (message.id != null && $Object.hasOwnProperty.call(message, "id"))
                            object.id = message.id;
                        if (message.objectGeneration != null && $Object.hasOwnProperty.call(message, "objectGeneration"))
                            if (typeof $BigInt !== "undefined" && options.longs === $BigInt)
                                object.objectGeneration = typeof message.objectGeneration === "number" ? $BigInt(message.objectGeneration) : $util.Long.fromBits(message.objectGeneration.low >>> 0, message.objectGeneration.high >>> 0, true).toBigInt();
                            else if (typeof message.objectGeneration === "number")
                                object.objectGeneration = options.longs === $String ? $String(message.objectGeneration) : message.objectGeneration;
                            else
                                object.objectGeneration = options.longs === $String ? $util.Long.prototype.toString.call(message.objectGeneration) : options.longs === $Number ? new $util.LongBits(message.objectGeneration.low >>> 0, message.objectGeneration.high >>> 0).toNumber(true) : message.objectGeneration;
                        if (message.expectedAuthorityOwnerGeneration != null && $Object.hasOwnProperty.call(message, "expectedAuthorityOwnerGeneration"))
                            if (typeof $BigInt !== "undefined" && options.longs === $BigInt)
                                object.expectedAuthorityOwnerGeneration = typeof message.expectedAuthorityOwnerGeneration === "number" ? $BigInt(message.expectedAuthorityOwnerGeneration) : $util.Long.fromBits(message.expectedAuthorityOwnerGeneration.low >>> 0, message.expectedAuthorityOwnerGeneration.high >>> 0, true).toBigInt();
                            else if (typeof message.expectedAuthorityOwnerGeneration === "number")
                                object.expectedAuthorityOwnerGeneration = options.longs === $String ? $String(message.expectedAuthorityOwnerGeneration) : message.expectedAuthorityOwnerGeneration;
                            else
                                object.expectedAuthorityOwnerGeneration = options.longs === $String ? $util.Long.prototype.toString.call(message.expectedAuthorityOwnerGeneration) : options.longs === $Number ? new $util.LongBits(message.expectedAuthorityOwnerGeneration.low >>> 0, message.expectedAuthorityOwnerGeneration.high >>> 0).toNumber(true) : message.expectedAuthorityOwnerGeneration;
                        return object;
                    };

                    /**
                     * Converts this OwnedObject to JSON.
                     * @function toJSON
                     * @memberof zlink.experiment.service.v1.OwnedObject
                     * @instance
                     * @returns {Object.<string,*>} JSON object
                     */
                    OwnedObject.prototype.toJSON = function() {
                        return OwnedObject.toObject(this, $protobuf.util.toJSONOptions);
                    };

                    /**
                     * Gets the type url for OwnedObject
                     * @function getTypeUrl
                     * @memberof zlink.experiment.service.v1.OwnedObject
                     * @static
                     * @param {string} [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns {string} The type url
                     */
                    OwnedObject.getTypeUrl = function(prefix) {
                        if (prefix === $undefined)
                            prefix = "type.googleapis.com";
                        return prefix + "/zlink.experiment.service.v1.OwnedObject";
                    };

                    return OwnedObject;
                })();

                v1.InstanceSpot = (function() {

                    /**
                     * Properties of an InstanceSpot.
                     * @typedef {Object} zlink.experiment.service.v1.InstanceSpot.$Properties
                     * @property {string|null} [instanceType] InstanceSpot instanceType
                     * @property {string|null} [spotId] InstanceSpot spotId
                     * @property {number|Long|null} [objectGeneration] InstanceSpot objectGeneration
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */

                    /**
                     * Properties of an InstanceSpot.
                     * @memberof zlink.experiment.service.v1
                     * @interface IInstanceSpot
                     * @augments zlink.experiment.service.v1.InstanceSpot.$Properties
                     * @deprecated Use zlink.experiment.service.v1.InstanceSpot.$Properties instead.
                     */

                    /**
                     * Shape of an InstanceSpot.
                     * @typedef {zlink.experiment.service.v1.InstanceSpot.$Properties} zlink.experiment.service.v1.InstanceSpot.$Shape
                     */

                    /**
                     * Constructs a new InstanceSpot.
                     * @memberof zlink.experiment.service.v1
                     * @classdesc Represents an InstanceSpot.
                     * @constructor
                     * @param {zlink.experiment.service.v1.InstanceSpot.$Properties=} [properties] Properties to set
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */
                    var InstanceSpot = function (properties) {
                        if (properties)
                            for (var keys = $Object.keys(properties), i = 0; i < keys.length; ++i)
                                if (properties[keys[i]] != null && keys[i] !== "__proto__")
                                    this[keys[i]] = properties[keys[i]];
                    };

                    /**
                     * InstanceSpot instanceType.
                     * @member {string} instanceType
                     * @memberof zlink.experiment.service.v1.InstanceSpot
                     * @instance
                     */
                    InstanceSpot.prototype.instanceType = "";

                    /**
                     * InstanceSpot spotId.
                     * @member {string} spotId
                     * @memberof zlink.experiment.service.v1.InstanceSpot
                     * @instance
                     */
                    InstanceSpot.prototype.spotId = "";

                    /**
                     * InstanceSpot objectGeneration.
                     * @member {number|Long} objectGeneration
                     * @memberof zlink.experiment.service.v1.InstanceSpot
                     * @instance
                     */
                    InstanceSpot.prototype.objectGeneration = $util.Long ? $util.Long.fromBits(0,0,true) : 0;

                    /**
                     * Creates a new InstanceSpot instance using the specified properties.
                     * @function create
                     * @memberof zlink.experiment.service.v1.InstanceSpot
                     * @static
                     * @param {zlink.experiment.service.v1.InstanceSpot.$Properties=} [properties] Properties to set
                     * @returns {zlink.experiment.service.v1.InstanceSpot} InstanceSpot instance
                     * @type {{
                     *   (properties: zlink.experiment.service.v1.InstanceSpot.$Shape): zlink.experiment.service.v1.InstanceSpot & zlink.experiment.service.v1.InstanceSpot.$Shape;
                     *   (properties?: zlink.experiment.service.v1.InstanceSpot.$Properties): zlink.experiment.service.v1.InstanceSpot;
                     * }}
                     */
                    InstanceSpot.create = function(properties) {
                        return new InstanceSpot(properties);
                    };

                    /**
                     * Encodes the specified InstanceSpot message. Does not implicitly {@link zlink.experiment.service.v1.InstanceSpot.verify|verify} messages.
                     * @function encode
                     * @memberof zlink.experiment.service.v1.InstanceSpot
                     * @static
                     * @param {zlink.experiment.service.v1.InstanceSpot.$Properties} message InstanceSpot message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    InstanceSpot.encode = function (message, writer, _depth) {
                        if (!writer)
                            writer = $Writer.create();
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        if (message.instanceType != null && $Object.hasOwnProperty.call(message, "instanceType") && message.instanceType !== "")
                            writer.uint32(/* id 1, wireType 2 =*/10).string(message.instanceType);
                        if (message.spotId != null && $Object.hasOwnProperty.call(message, "spotId") && message.spotId !== "")
                            writer.uint32(/* id 2, wireType 2 =*/18).string(message.spotId);
                        if (message.objectGeneration != null && $Object.hasOwnProperty.call(message, "objectGeneration") && (typeof message.objectGeneration === "object" ? message.objectGeneration.low || message.objectGeneration.high : message.objectGeneration !== 0))
                            writer.uint32(/* id 3, wireType 1 =*/25).fixed64(message.objectGeneration);
                        if (message.$unknowns != null && $Object.hasOwnProperty.call(message, "$unknowns"))
                            for (var i = 0; i < message.$unknowns.length; ++i)
                                writer.raw(message.$unknowns[i]);
                        return writer;
                    };

                    /**
                     * Encodes the specified InstanceSpot message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.InstanceSpot.verify|verify} messages.
                     * @function encodeDelimited
                     * @memberof zlink.experiment.service.v1.InstanceSpot
                     * @static
                     * @param {zlink.experiment.service.v1.InstanceSpot.$Properties} message InstanceSpot message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    InstanceSpot.encodeDelimited = function(message, writer) {
                        return this.encode(message, (writer || $Writer.create()).fork()).ldelim();
                    };

                    /**
                     * Decodes an InstanceSpot message from the specified reader or buffer.
                     * @function decode
                     * @memberof zlink.experiment.service.v1.InstanceSpot
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @param {number} [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.InstanceSpot & zlink.experiment.service.v1.InstanceSpot.$Shape} InstanceSpot
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    InstanceSpot.decode = function (reader, length, _end, _depth, _target) {
                        if (!(reader instanceof $Reader))
                            reader = $Reader.create(reader);
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $Reader.recursionLimit)
                            throw $Error("max depth exceeded");
                        var end, message, value;
                        if (length === $undefined)
                            end = reader.len;
                        else {
                            end = reader.pos + length;
                            if (end > reader.len)
                                throw $RangeError("index out of range");
                            length = reader.len;
                            reader.len = end;
                        }
                        message = _target || new $root.zlink.experiment.service.v1.InstanceSpot();
                        while (reader.pos < end) {
                            var start = reader.pos;
                            var tag = reader.tag();
                            if (tag === _end) {
                                _end = $undefined;
                                break;
                            }
                            var wireType = tag & 7;
                            switch (tag >>>= 3) {
                            case 1: {
                                    if (wireType !== 2)
                                        break;
                                    if ((value = reader.stringVerify()).length)
                                        message.instanceType = value;
                                    else
                                        delete message.instanceType;
                                    continue;
                                }
                            case 2: {
                                    if (wireType !== 2)
                                        break;
                                    if ((value = reader.stringVerify()).length)
                                        message.spotId = value;
                                    else
                                        delete message.spotId;
                                    continue;
                                }
                            case 3: {
                                    if (wireType !== 1)
                                        break;
                                    if (typeof (value = reader.fixed64()) === "object" ? value.low || value.high : value !== 0)
                                        message.objectGeneration = value;
                                    else
                                        delete message.objectGeneration;
                                    continue;
                                }
                            }
                            reader.skipType(wireType, _depth, tag);
                            if (!reader.discardUnknown) {
                                $util.makeProp(message, "$unknowns", false);
                                (message.$unknowns || (message.$unknowns = [])).push(reader.raw(start, reader.pos));
                            }
                        }
                        if (length !== $undefined) {
                            if (reader.pos !== end)
                                throw $RangeError("index out of range");
                            reader.len = length;
                        }
                        if (_end !== $undefined)
                            throw $Error("missing end group");
                        return message;
                    };

                    /**
                     * Decodes an InstanceSpot message from the specified reader or buffer, length delimited.
                     * @function decodeDelimited
                     * @memberof zlink.experiment.service.v1.InstanceSpot
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.InstanceSpot & zlink.experiment.service.v1.InstanceSpot.$Shape} InstanceSpot
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    InstanceSpot.decodeDelimited = function(reader) {
                        if (!(reader instanceof $Reader))
                            reader = new $Reader(reader);
                        return this.decode(reader, reader.size());
                    };

                    /**
                     * Verifies an InstanceSpot message.
                     * @function verify
                     * @memberof zlink.experiment.service.v1.InstanceSpot
                     * @static
                     * @param {Object.<string,*>} message Plain object to verify
                     * @returns {string|null} `null` if valid, otherwise the reason why it is not
                     */
                    InstanceSpot.verify = function (message, _depth) {
                        if (typeof message !== "object" || message === null)
                            return "object expected";
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            return "max depth exceeded";
                        if (message.instanceType != null && $Object.hasOwnProperty.call(message, "instanceType"))
                            if (!$util.isString(message.instanceType))
                                return "instanceType: string expected";
                        if (message.spotId != null && $Object.hasOwnProperty.call(message, "spotId"))
                            if (!$util.isString(message.spotId))
                                return "spotId: string expected";
                        if (message.objectGeneration != null && $Object.hasOwnProperty.call(message, "objectGeneration"))
                            if (!$util.isInteger(message.objectGeneration) && !(message.objectGeneration && $util.isInteger(message.objectGeneration.low) && $util.isInteger(message.objectGeneration.high)))
                                return "objectGeneration: integer|Long expected";
                        return null;
                    };

                    /**
                     * Creates an InstanceSpot message from a plain object. Also converts values to their respective internal types.
                     * @function fromObject
                     * @memberof zlink.experiment.service.v1.InstanceSpot
                     * @static
                     * @param {Object.<string,*>} object Plain object
                     * @returns {zlink.experiment.service.v1.InstanceSpot} InstanceSpot
                     */
                    InstanceSpot.fromObject = function (object, _depth) {
                        if (object instanceof $root.zlink.experiment.service.v1.InstanceSpot)
                            return object;
                        if (!$util.isObject(object))
                            throw $TypeError(".zlink.experiment.service.v1.InstanceSpot: object expected");
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var message = new $root.zlink.experiment.service.v1.InstanceSpot();
                        if (object.instanceType != null)
                            if (typeof object.instanceType !== "string" || object.instanceType.length)
                                message.instanceType = $String(object.instanceType);
                        if (object.spotId != null)
                            if (typeof object.spotId !== "string" || object.spotId.length)
                                message.spotId = $String(object.spotId);
                        if (object.objectGeneration != null)
                            if (typeof object.objectGeneration === "object" ? object.objectGeneration.low || object.objectGeneration.high : $Number(object.objectGeneration) !== 0)
                                if ($util.Long)
                                    message.objectGeneration = $util.Long.fromValue(object.objectGeneration, true);
                                else if (typeof object.objectGeneration === "string")
                                    message.objectGeneration = $parseInt(object.objectGeneration, 10);
                                else if (typeof object.objectGeneration === "number")
                                    message.objectGeneration = object.objectGeneration;
                                else if (typeof object.objectGeneration === "object")
                                    message.objectGeneration = new $util.LongBits(object.objectGeneration.low >>> 0, object.objectGeneration.high >>> 0).toNumber(true);
                        return message;
                    };

                    /**
                     * Creates a plain object from an InstanceSpot message. Also converts values to other types if specified.
                     * @function toObject
                     * @memberof zlink.experiment.service.v1.InstanceSpot
                     * @static
                     * @param {zlink.experiment.service.v1.InstanceSpot} message InstanceSpot
                     * @param {$protobuf.IConversionOptions} [options] Conversion options
                     * @returns {Object.<string,*>} Plain object
                     */
                    InstanceSpot.toObject = function (message, options, _depth) {
                        if (!options)
                            options = {};
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var object = {};
                        if (options.defaults) {
                            object.instanceType = "";
                            object.spotId = "";
                            if ($util.Long) {
                                var long = new $util.Long(0, 0, true);
                                object.objectGeneration = options.longs === $String ? long.toString() : options.longs === $Number ? long.toNumber() : typeof $BigInt !== "undefined" && options.longs === $BigInt ? long.toBigInt() : long;
                            } else
                                object.objectGeneration = options.longs === $String ? "0" : typeof $BigInt !== "undefined" && options.longs === $BigInt ? $BigInt("0") : 0;
                        }
                        if (message.instanceType != null && $Object.hasOwnProperty.call(message, "instanceType"))
                            object.instanceType = message.instanceType;
                        if (message.spotId != null && $Object.hasOwnProperty.call(message, "spotId"))
                            object.spotId = message.spotId;
                        if (message.objectGeneration != null && $Object.hasOwnProperty.call(message, "objectGeneration"))
                            if (typeof $BigInt !== "undefined" && options.longs === $BigInt)
                                object.objectGeneration = typeof message.objectGeneration === "number" ? $BigInt(message.objectGeneration) : $util.Long.fromBits(message.objectGeneration.low >>> 0, message.objectGeneration.high >>> 0, true).toBigInt();
                            else if (typeof message.objectGeneration === "number")
                                object.objectGeneration = options.longs === $String ? $String(message.objectGeneration) : message.objectGeneration;
                            else
                                object.objectGeneration = options.longs === $String ? $util.Long.prototype.toString.call(message.objectGeneration) : options.longs === $Number ? new $util.LongBits(message.objectGeneration.low >>> 0, message.objectGeneration.high >>> 0).toNumber(true) : message.objectGeneration;
                        return object;
                    };

                    /**
                     * Converts this InstanceSpot to JSON.
                     * @function toJSON
                     * @memberof zlink.experiment.service.v1.InstanceSpot
                     * @instance
                     * @returns {Object.<string,*>} JSON object
                     */
                    InstanceSpot.prototype.toJSON = function() {
                        return InstanceSpot.toObject(this, $protobuf.util.toJSONOptions);
                    };

                    /**
                     * Gets the type url for InstanceSpot
                     * @function getTypeUrl
                     * @memberof zlink.experiment.service.v1.InstanceSpot
                     * @static
                     * @param {string} [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns {string} The type url
                     */
                    InstanceSpot.getTypeUrl = function(prefix) {
                        if (prefix === $undefined)
                            prefix = "type.googleapis.com";
                        return prefix + "/zlink.experiment.service.v1.InstanceSpot";
                    };

                    return InstanceSpot;
                })();

                v1.ObjectIdentity = (function() {

                    /**
                     * Properties of an ObjectIdentity.
                     * @typedef {Object} zlink.experiment.service.v1.ObjectIdentity.$Properties
                     * @property {zlink.experiment.service.v1.OwnedObject.$Properties|null} [actor] ObjectIdentity actor
                     * @property {zlink.experiment.service.v1.OwnedObject.$Properties|null} [userSpot] ObjectIdentity userSpot
                     * @property {zlink.experiment.service.v1.InstanceSpot.$Properties|null} [instanceSpot] ObjectIdentity instanceSpot
                     * @property {"actor"|"userSpot"|"instanceSpot"} [kind] ObjectIdentity kind
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */

                    /**
                     * Properties of an ObjectIdentity.
                     * @memberof zlink.experiment.service.v1
                     * @interface IObjectIdentity
                     * @augments zlink.experiment.service.v1.ObjectIdentity.$Properties
                     * @deprecated Use zlink.experiment.service.v1.ObjectIdentity.$Properties instead.
                     */

                    /**
                     * Narrowed shape of an ObjectIdentity.
                     * @typedef {{
                     *   actor?: zlink.experiment.service.v1.OwnedObject.$Shape|null;
                     *   userSpot?: zlink.experiment.service.v1.OwnedObject.$Shape|null;
                     *   instanceSpot?: zlink.experiment.service.v1.InstanceSpot.$Shape|null;
                     *   $unknowns?: Array.<Uint8Array>;
                     * } & (
                     *   ({ kind?: undefined; actor?: null; userSpot?: null; instanceSpot?: null }|{ kind?: "actor"; actor: zlink.experiment.service.v1.OwnedObject.$Shape; userSpot?: null; instanceSpot?: null }|{ kind?: "userSpot"; actor?: null; userSpot: zlink.experiment.service.v1.OwnedObject.$Shape; instanceSpot?: null }|{ kind?: "instanceSpot"; actor?: null; userSpot?: null; instanceSpot: zlink.experiment.service.v1.InstanceSpot.$Shape })
                     * )} zlink.experiment.service.v1.ObjectIdentity.$Shape
                     */

                    /**
                     * Constructs a new ObjectIdentity.
                     * @memberof zlink.experiment.service.v1
                     * @classdesc Represents an ObjectIdentity.
                     * @constructor
                     * @param {zlink.experiment.service.v1.ObjectIdentity.$Properties=} [properties] Properties to set
                     * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                     */
                    var ObjectIdentity = function (properties) {
                        if (properties)
                            for (var keys = $Object.keys(properties), i = 0; i < keys.length; ++i)
                                if (properties[keys[i]] != null && keys[i] !== "__proto__")
                                    this[keys[i]] = properties[keys[i]];
                    };

                    /**
                     * ObjectIdentity actor.
                     * @member {zlink.experiment.service.v1.OwnedObject.$Properties|null|undefined} actor
                     * @memberof zlink.experiment.service.v1.ObjectIdentity
                     * @instance
                     */
                    ObjectIdentity.prototype.actor = null;

                    /**
                     * ObjectIdentity userSpot.
                     * @member {zlink.experiment.service.v1.OwnedObject.$Properties|null|undefined} userSpot
                     * @memberof zlink.experiment.service.v1.ObjectIdentity
                     * @instance
                     */
                    ObjectIdentity.prototype.userSpot = null;

                    /**
                     * ObjectIdentity instanceSpot.
                     * @member {zlink.experiment.service.v1.InstanceSpot.$Properties|null|undefined} instanceSpot
                     * @memberof zlink.experiment.service.v1.ObjectIdentity
                     * @instance
                     */
                    ObjectIdentity.prototype.instanceSpot = null;

                    // OneOf field names bound to virtual getters and setters
                    var $oneOfFields;

                    /**
                     * ObjectIdentity kind.
                     * @member {"actor"|"userSpot"|"instanceSpot"|undefined} kind
                     * @memberof zlink.experiment.service.v1.ObjectIdentity
                     * @instance
                     */
                    $Object.defineProperty(ObjectIdentity.prototype, "kind", {
                        get: $util.oneOfGetter($oneOfFields = ["actor", "userSpot", "instanceSpot"]),
                        set: $util.oneOfSetter($oneOfFields)
                    });

                    /**
                     * Creates a new ObjectIdentity instance using the specified properties.
                     * @function create
                     * @memberof zlink.experiment.service.v1.ObjectIdentity
                     * @static
                     * @param {zlink.experiment.service.v1.ObjectIdentity.$Properties=} [properties] Properties to set
                     * @returns {zlink.experiment.service.v1.ObjectIdentity} ObjectIdentity instance
                     * @type {{
                     *   (properties: zlink.experiment.service.v1.ObjectIdentity.$Shape): zlink.experiment.service.v1.ObjectIdentity & zlink.experiment.service.v1.ObjectIdentity.$Shape;
                     *   (properties?: zlink.experiment.service.v1.ObjectIdentity.$Properties): zlink.experiment.service.v1.ObjectIdentity;
                     * }}
                     */
                    ObjectIdentity.create = function(properties) {
                        return new ObjectIdentity(properties);
                    };

                    /**
                     * Encodes the specified ObjectIdentity message. Does not implicitly {@link zlink.experiment.service.v1.ObjectIdentity.verify|verify} messages.
                     * @function encode
                     * @memberof zlink.experiment.service.v1.ObjectIdentity
                     * @static
                     * @param {zlink.experiment.service.v1.ObjectIdentity.$Properties} message ObjectIdentity message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    ObjectIdentity.encode = function (message, writer, _depth) {
                        if (!writer)
                            writer = $Writer.create();
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        if (message.actor != null && $Object.hasOwnProperty.call(message, "actor"))
                            $root.zlink.experiment.service.v1.OwnedObject.encode(message.actor, writer.uint32(/* id 1, wireType 2 =*/10).fork(), _depth + 1).ldelim();
                        if (message.userSpot != null && $Object.hasOwnProperty.call(message, "userSpot"))
                            $root.zlink.experiment.service.v1.OwnedObject.encode(message.userSpot, writer.uint32(/* id 2, wireType 2 =*/18).fork(), _depth + 1).ldelim();
                        if (message.instanceSpot != null && $Object.hasOwnProperty.call(message, "instanceSpot"))
                            $root.zlink.experiment.service.v1.InstanceSpot.encode(message.instanceSpot, writer.uint32(/* id 3, wireType 2 =*/26).fork(), _depth + 1).ldelim();
                        if (message.$unknowns != null && $Object.hasOwnProperty.call(message, "$unknowns"))
                            for (var i = 0; i < message.$unknowns.length; ++i)
                                writer.raw(message.$unknowns[i]);
                        return writer;
                    };

                    /**
                     * Encodes the specified ObjectIdentity message, length delimited. Does not implicitly {@link zlink.experiment.service.v1.ObjectIdentity.verify|verify} messages.
                     * @function encodeDelimited
                     * @memberof zlink.experiment.service.v1.ObjectIdentity
                     * @static
                     * @param {zlink.experiment.service.v1.ObjectIdentity.$Properties} message ObjectIdentity message or plain object to encode
                     * @param {$protobuf.Writer} [writer] Writer to encode to
                     * @returns {$protobuf.Writer} Writer
                     */
                    ObjectIdentity.encodeDelimited = function(message, writer) {
                        return this.encode(message, (writer || $Writer.create()).fork()).ldelim();
                    };

                    /**
                     * Decodes an ObjectIdentity message from the specified reader or buffer.
                     * @function decode
                     * @memberof zlink.experiment.service.v1.ObjectIdentity
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @param {number} [length] Message length if known beforehand
                     * @returns {zlink.experiment.service.v1.ObjectIdentity & zlink.experiment.service.v1.ObjectIdentity.$Shape} ObjectIdentity
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    ObjectIdentity.decode = function (reader, length, _end, _depth, _target) {
                        if (!(reader instanceof $Reader))
                            reader = $Reader.create(reader);
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $Reader.recursionLimit)
                            throw $Error("max depth exceeded");
                        var end, message;
                        if (length === $undefined)
                            end = reader.len;
                        else {
                            end = reader.pos + length;
                            if (end > reader.len)
                                throw $RangeError("index out of range");
                            length = reader.len;
                            reader.len = end;
                        }
                        message = _target || new $root.zlink.experiment.service.v1.ObjectIdentity();
                        while (reader.pos < end) {
                            var start = reader.pos;
                            var tag = reader.tag();
                            if (tag === _end) {
                                _end = $undefined;
                                break;
                            }
                            var wireType = tag & 7;
                            switch (tag >>>= 3) {
                            case 1: {
                                    if (wireType !== 2)
                                        break;
                                    message.actor = $root.zlink.experiment.service.v1.OwnedObject.decode(reader, reader.size(), $undefined, _depth + 1, message.actor);
                                    message.kind = "actor";
                                    continue;
                                }
                            case 2: {
                                    if (wireType !== 2)
                                        break;
                                    message.userSpot = $root.zlink.experiment.service.v1.OwnedObject.decode(reader, reader.size(), $undefined, _depth + 1, message.userSpot);
                                    message.kind = "userSpot";
                                    continue;
                                }
                            case 3: {
                                    if (wireType !== 2)
                                        break;
                                    message.instanceSpot = $root.zlink.experiment.service.v1.InstanceSpot.decode(reader, reader.size(), $undefined, _depth + 1, message.instanceSpot);
                                    message.kind = "instanceSpot";
                                    continue;
                                }
                            }
                            reader.skipType(wireType, _depth, tag);
                            if (!reader.discardUnknown) {
                                $util.makeProp(message, "$unknowns", false);
                                (message.$unknowns || (message.$unknowns = [])).push(reader.raw(start, reader.pos));
                            }
                        }
                        if (length !== $undefined) {
                            if (reader.pos !== end)
                                throw $RangeError("index out of range");
                            reader.len = length;
                        }
                        if (_end !== $undefined)
                            throw $Error("missing end group");
                        return message;
                    };

                    /**
                     * Decodes an ObjectIdentity message from the specified reader or buffer, length delimited.
                     * @function decodeDelimited
                     * @memberof zlink.experiment.service.v1.ObjectIdentity
                     * @static
                     * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                     * @returns {zlink.experiment.service.v1.ObjectIdentity & zlink.experiment.service.v1.ObjectIdentity.$Shape} ObjectIdentity
                     * @throws {Error} If the payload is not a reader or valid buffer
                     * @throws {$protobuf.util.ProtocolError} If required fields are missing
                     */
                    ObjectIdentity.decodeDelimited = function(reader) {
                        if (!(reader instanceof $Reader))
                            reader = new $Reader(reader);
                        return this.decode(reader, reader.size());
                    };

                    /**
                     * Verifies an ObjectIdentity message.
                     * @function verify
                     * @memberof zlink.experiment.service.v1.ObjectIdentity
                     * @static
                     * @param {Object.<string,*>} message Plain object to verify
                     * @returns {string|null} `null` if valid, otherwise the reason why it is not
                     */
                    ObjectIdentity.verify = function (message, _depth) {
                        if (typeof message !== "object" || message === null)
                            return "object expected";
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            return "max depth exceeded";
                        var properties = {};
                        if (message.actor != null && $Object.hasOwnProperty.call(message, "actor")) {
                            properties.kind = 1;
                            {
                                var error = $root.zlink.experiment.service.v1.OwnedObject.verify(message.actor, _depth + 1);
                                if (error)
                                    return "actor." + error;
                            }
                        }
                        if (message.userSpot != null && $Object.hasOwnProperty.call(message, "userSpot")) {
                            if (properties.kind === 1)
                                return "kind: multiple values";
                            properties.kind = 1;
                            {
                                var error = $root.zlink.experiment.service.v1.OwnedObject.verify(message.userSpot, _depth + 1);
                                if (error)
                                    return "userSpot." + error;
                            }
                        }
                        if (message.instanceSpot != null && $Object.hasOwnProperty.call(message, "instanceSpot")) {
                            if (properties.kind === 1)
                                return "kind: multiple values";
                            properties.kind = 1;
                            {
                                var error = $root.zlink.experiment.service.v1.InstanceSpot.verify(message.instanceSpot, _depth + 1);
                                if (error)
                                    return "instanceSpot." + error;
                            }
                        }
                        return null;
                    };

                    /**
                     * Creates an ObjectIdentity message from a plain object. Also converts values to their respective internal types.
                     * @function fromObject
                     * @memberof zlink.experiment.service.v1.ObjectIdentity
                     * @static
                     * @param {Object.<string,*>} object Plain object
                     * @returns {zlink.experiment.service.v1.ObjectIdentity} ObjectIdentity
                     */
                    ObjectIdentity.fromObject = function (object, _depth) {
                        if (object instanceof $root.zlink.experiment.service.v1.ObjectIdentity)
                            return object;
                        if (!$util.isObject(object))
                            throw $TypeError(".zlink.experiment.service.v1.ObjectIdentity: object expected");
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var message = new $root.zlink.experiment.service.v1.ObjectIdentity();
                        if (object.actor != null) {
                            if (!$util.isObject(object.actor))
                                throw $TypeError(".zlink.experiment.service.v1.ObjectIdentity.actor: object expected");
                            message.actor = $root.zlink.experiment.service.v1.OwnedObject.fromObject(object.actor, _depth + 1);
                        }
                        if (object.userSpot != null) {
                            if (!$util.isObject(object.userSpot))
                                throw $TypeError(".zlink.experiment.service.v1.ObjectIdentity.userSpot: object expected");
                            message.userSpot = $root.zlink.experiment.service.v1.OwnedObject.fromObject(object.userSpot, _depth + 1);
                        }
                        if (object.instanceSpot != null) {
                            if (!$util.isObject(object.instanceSpot))
                                throw $TypeError(".zlink.experiment.service.v1.ObjectIdentity.instanceSpot: object expected");
                            message.instanceSpot = $root.zlink.experiment.service.v1.InstanceSpot.fromObject(object.instanceSpot, _depth + 1);
                        }
                        return message;
                    };

                    /**
                     * Creates a plain object from an ObjectIdentity message. Also converts values to other types if specified.
                     * @function toObject
                     * @memberof zlink.experiment.service.v1.ObjectIdentity
                     * @static
                     * @param {zlink.experiment.service.v1.ObjectIdentity} message ObjectIdentity
                     * @param {$protobuf.IConversionOptions} [options] Conversion options
                     * @returns {Object.<string,*>} Plain object
                     */
                    ObjectIdentity.toObject = function (message, options, _depth) {
                        if (!options)
                            options = {};
                        if (_depth === $undefined)
                            _depth = 0;
                        if (_depth > $util.recursionLimit)
                            throw $Error("max depth exceeded");
                        var object = {};
                        if (message.actor != null && $Object.hasOwnProperty.call(message, "actor")) {
                            object.actor = $root.zlink.experiment.service.v1.OwnedObject.toObject(message.actor, options, _depth + 1);
                            if (options.oneofs)
                                object.kind = "actor";
                        }
                        if (message.userSpot != null && $Object.hasOwnProperty.call(message, "userSpot")) {
                            object.userSpot = $root.zlink.experiment.service.v1.OwnedObject.toObject(message.userSpot, options, _depth + 1);
                            if (options.oneofs)
                                object.kind = "userSpot";
                        }
                        if (message.instanceSpot != null && $Object.hasOwnProperty.call(message, "instanceSpot")) {
                            object.instanceSpot = $root.zlink.experiment.service.v1.InstanceSpot.toObject(message.instanceSpot, options, _depth + 1);
                            if (options.oneofs)
                                object.kind = "instanceSpot";
                        }
                        return object;
                    };

                    /**
                     * Converts this ObjectIdentity to JSON.
                     * @function toJSON
                     * @memberof zlink.experiment.service.v1.ObjectIdentity
                     * @instance
                     * @returns {Object.<string,*>} JSON object
                     */
                    ObjectIdentity.prototype.toJSON = function() {
                        return ObjectIdentity.toObject(this, $protobuf.util.toJSONOptions);
                    };

                    /**
                     * Gets the type url for ObjectIdentity
                     * @function getTypeUrl
                     * @memberof zlink.experiment.service.v1.ObjectIdentity
                     * @static
                     * @param {string} [prefix] Custom type url prefix, defaults to `"type.googleapis.com"`
                     * @returns {string} The type url
                     */
                    ObjectIdentity.getTypeUrl = function(prefix) {
                        if (prefix === $undefined)
                            prefix = "type.googleapis.com";
                        return prefix + "/zlink.experiment.service.v1.ObjectIdentity";
                    };

                    return ObjectIdentity;
                })();

                return v1;
            })();

            return service;
        })();

        return experiment;
    })();

    return zlink;
})();

module.exports = $root;
