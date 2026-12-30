// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.tools.blocks;

import static org.assertj.core.api.Assertions.assertThat;

import com.hedera.hapi.block.stream.trace.SlotRead;
import com.hedera.hapi.node.base.ContractID;
import com.hedera.hapi.node.contract.CreatedContractIds;
import com.hedera.hapi.node.contract.EvmTransactionResult;
import com.hedera.pbj.runtime.ParseException;
import com.hedera.pbj.runtime.io.buffer.Bytes;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/// Tests that the block stream fields added in consensus node 0.80 survive a PBJ round trip with the
/// protobuf sources the block node is built from. Strict parsing fails on fields outside the schema,
/// so a pass also shows the pinned sources define them.
@DisplayName("Consensus node 0.80 block stream fields")
class CnProtoFieldsTest {
    private static final ContractID FIRST_CREATED =
            ContractID.newBuilder().contractNum(1001).build();
    private static final ContractID SECOND_CREATED =
            ContractID.newBuilder().contractNum(1002).build();

    /// This test aims to assert that `EvmTransactionResult.created_contract_ids` keeps every created
    /// contract id, in order, through serialization and strict parsing.
    @Test
    @DisplayName("EvmTransactionResult keeps created_contract_ids")
    void evmTransactionResultKeepsCreatedContractIds() throws ParseException {
        final EvmTransactionResult original = EvmTransactionResult.newBuilder()
                .gasUsed(21_000)
                .createdContractIds(CreatedContractIds.newBuilder()
                        .contractIds(FIRST_CREATED, SECOND_CREATED)
                        .build())
                .build();

        final EvmTransactionResult parsed =
                EvmTransactionResult.PROTOBUF.parseStrict(EvmTransactionResult.PROTOBUF.toBytes(original));

        assertThat(parsed.createdContractIdsOrThrow().contractIds()).containsExactly(FIRST_CREATED, SECOND_CREATED);
        assertThat(parsed).isEqualTo(original);
    }

    /// This test aims to assert that `SlotRead.written_value` survives strict parsing, including a
    /// write of the empty value, and that a slot that was only read stays without a written value.
    @Test
    @DisplayName("SlotRead keeps written_value and tells an empty write from no write")
    void slotReadKeepsWrittenValue() throws ParseException {
        final Bytes readValue = Bytes.wrap(new byte[] {1, 2, 3});
        final SlotRead written = SlotRead.newBuilder()
                .index(7)
                .readValue(readValue)
                .writtenValue(Bytes.wrap(new byte[] {4, 5, 6}))
                .build();
        final SlotRead clearedToEmpty =
                written.copyBuilder().writtenValue(Bytes.EMPTY).build();
        final SlotRead readOnly =
                SlotRead.newBuilder().index(7).readValue(readValue).build();

        assertThat(roundTrip(written).writtenValue()).isEqualTo(Bytes.wrap(new byte[] {4, 5, 6}));
        assertThat(roundTrip(clearedToEmpty).writtenValue()).isEqualTo(Bytes.EMPTY);
        assertThat(roundTrip(readOnly).writtenValue()).isNull();
    }

    private static SlotRead roundTrip(final SlotRead slotRead) throws ParseException {
        final SlotRead parsed = SlotRead.PROTOBUF.parseStrict(SlotRead.PROTOBUF.toBytes(slotRead));
        assertThat(parsed).isEqualTo(slotRead);
        return parsed;
    }
}
