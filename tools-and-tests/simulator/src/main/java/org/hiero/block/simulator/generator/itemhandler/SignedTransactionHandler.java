// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.simulator.generator.itemhandler;

import com.google.protobuf.ByteString;
import com.hedera.hapi.block.stream.protoc.BlockItem;
import com.hedera.hapi.node.transaction.SignedTransaction;
import com.hedera.pbj.runtime.io.WritableSequentialData;
import com.hedera.pbj.runtime.io.buffer.Bytes;
import com.hedera.pbj.runtime.io.stream.WritableStreamingData;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Handler for event transactions in the block stream.
 * Creates and manages event transaction items representing blockchain transactions.
 */
public class SignedTransactionHandler extends AbstractBlockItemHandler {
    private final int bodyBytes;

    /** Creates a handler for a transaction with an empty body. */
    public SignedTransactionHandler() {
        this(0);
    }

    /**
     * Creates a handler for a transaction whose body has the given size, so crafted blocks can be as large
     * as real ones. Half of the body is random and half is zeros: every transaction differs, and the body
     * compresses about 2:1, close to real blocks.
     *
     * @param bodyBytes the body size in bytes, {@code 0} for an empty body
     */
    public SignedTransactionHandler(final int bodyBytes) {
        this.bodyBytes = bodyBytes;
    }

    @Override
    public BlockItem getItem() {
        if (blockItem == null) {
            final var out = new ByteArrayOutputStream();
            WritableSequentialData data = new WritableStreamingData(out);
            try {
                SignedTransaction.PROTOBUF.write(createSignedTransaction(), data);
            } catch (IOException e) {
                throw new AssertionError("Failed to get transaction bytes", e);
            }

            // Create a new BlockItem with the signed transaction
            blockItem = BlockItem.newBuilder()
                    .setSignedTransaction(ByteString.copyFrom(out.toByteArray()))
                    .build();
        }
        return blockItem;
    }

    private SignedTransaction createSignedTransaction() {
        // The body is opaque filler rather than an encoded transaction, which we don't have. It only gives the
        // transaction a realistic size; the results in the transaction result item and others don't depend on it.
        if (bodyBytes == 0) {
            return SignedTransaction.newBuilder().build();
        }
        final byte[] body = new byte[bodyBytes];
        final byte[] randomHalf = new byte[bodyBytes / 2];
        ThreadLocalRandom.current().nextBytes(randomHalf);
        System.arraycopy(randomHalf, 0, body, 0, randomHalf.length);
        return SignedTransaction.newBuilder().bodyBytes(Bytes.wrap(body)).build();
    }
}
