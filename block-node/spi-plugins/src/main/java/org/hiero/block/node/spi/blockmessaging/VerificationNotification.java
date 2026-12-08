// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.spi.blockmessaging;

import java.util.Objects;

/// Notification that a block failed verification. It is sent on the block notification ring to every block
/// notification handler and carries no block data. A block that passed verification is sent as a
/// [VerifiedBlockEvent] on the verified block ring instead.
///
/// The failure info and the source are always set: a failure without them is a bug, so
/// construction fails at once and handlers never check for missing values.
///
/// The block number is negative only on a very rare occasion: a failure occurred before the
/// number of the block could be determined. It is then
/// [org.hiero.block.node.spi.BlockNodePlugin#UNKNOWN_BLOCK_NUMBER] and names no block, so a
/// handler must not treat it as one.
///
/// @param failureInfo the failure info, never `null`
/// @param blockNumber the block number this notification is for, or
///     [org.hiero.block.node.spi.BlockNodePlugin#UNKNOWN_BLOCK_NUMBER] in the very rare case that a
///     failure occurred before the number of the block could be determined
/// @param source      the source of the block that failed verification, never `null`
public record VerificationNotification(FailureInfo failureInfo, long blockNumber, BlockSource source) {
    /// Constructor, fails on any missing value.
    public VerificationNotification {
        Objects.requireNonNull(failureInfo, "A verification failure needs its failure info");
        Objects.requireNonNull(source, "A verification failure needs its source");
    }

    /// The type of failure when verification fails.
    public enum FailureType {
        /// This type indicates that the proof was bad
        BAD_BLOCK_PROOF,
        /// This type indicates that the block could not be parsed
        UNABLE_TO_PARSE,
        /// This type indicates that the block is missing a mandatory item
        MISSING_MANDATORY_ITEM,
        /// This type indicates that the block is missing a mandatory field (null)
        MISSING_MANDATORY_FIELD,
        /// This type indicates we have missing verification data. This includes we do not have TSS Data, RSA public
        /// keys, or we have witnessed a [java.security.NoSuchAlgorithmException].
        MISSING_VERIFICATION_DATA,
        /// This type indicates that the proof(s) provided for the block are not recognized
        UNRECOGNIZED_PROOF_TYPE,
        /// This type indicates that the block is of unsupported HAPI version
        UNSUPPORTED_HAPI_VERSION,
        /// This type indicates that the block contains an item type this version of the
        /// Block Node cannot process (a reserved or specific-handling field number per the
        /// block stream forward compatibility numbering rule); an upgrade is required
        UNSUPPORTED_ITEM_TYPE,
        /// This type indicates that the wire encoding parsed successfully, but the content
        /// is not a processable block stream (for example an item that carries more than one
        /// field, a mandatory once per block item that appears more than once, or a block
        /// hashed with an algorithm other than SHA-256, as declared by its header or shown by
        /// the size of its footer hashes)
        UNSUPPORTED_STREAM_FORMAT,
        /// This type indicates that the session was cancelled after the
        /// complete block was received, for example evicted from the active
        /// sessions buffer or shut down before completing
        CANCELLED,
        /// This type indicates that the session ended before the full block
        /// was received, for example the publisher started a new block and
        /// abandoned the current one, or an incomplete session was cancelled
        /// for any other reason
        CANCELLED_INCOMPLETE,
        /// This type indicates that an unknown error occurred
        UNKNOWN_ERROR
    }

    /// A simple record that shows us the reason of failed verification.
    ///
    /// We can see if the failure is informational, meaning it happened after
    /// successful verification of the same block (within reasonable recency)
    /// alongside the type of the failure.
    public record FailureInfo(FailureType failureType, boolean isInformational) {
        public FailureInfo {
            Objects.requireNonNull(failureType, "failureType cannot be null");
        }

        public static FailureInfo standard(final FailureType failureType) {
            return new FailureInfo(failureType, false);
        }

        public static FailureInfo informational(final FailureType failureType) {
            return new FailureInfo(failureType, true);
        }
    }
}
