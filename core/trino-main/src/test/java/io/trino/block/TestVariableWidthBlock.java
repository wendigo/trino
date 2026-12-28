/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.block;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.airlift.slice.XxHash64;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.block.VariableWidthBlockBuilder;
import io.trino.spi.type.VarcharType;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.IntStream;

import static io.airlift.slice.Slices.EMPTY_SLICE;
import static io.trino.spi.type.VarcharType.createUnboundedVarcharType;
import static java.lang.String.format;
import static java.util.Arrays.copyOfRange;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestVariableWidthBlock
        extends AbstractTestBlock
{
    @Test
    public void test()
    {
        Slice[] expectedValues = createExpectedValues(100);
        assertVariableWithValues(expectedValues);
        assertVariableWithValues(alternatingNullValues(expectedValues));
    }

    @Test
    public void testCopyRegion()
    {
        Slice[] expectedValues = createExpectedValues(100);
        Block block = createBlockBuilderWithValues(expectedValues).build();
        Block actual = block.copyRegion(10, 10);
        Block expected = createBlockBuilderWithValues(copyOfRange(expectedValues, 10, 20)).build();
        assertThat(actual.getPositionCount()).isEqualTo(expected.getPositionCount());
        assertThat(actual.getSizeInBytes()).isEqualTo(expected.getSizeInBytes());
    }

    @Test
    public void testCopyPositions()
    {
        Slice[] expectedValues = alternatingNullValues(createExpectedValues(100));
        BlockBuilder blockBuilder = createBlockBuilderWithValues(expectedValues);
        assertBlockFilteredPositions(expectedValues, blockBuilder.build(), 0, 2, 4, 6, 7, 9, 10, 16);
        assertBlockFilteredPositions(expectedValues, blockBuilder.build());
        assertBlockFilteredPositions(expectedValues, blockBuilder.build(), 1, 2, 3, 7, 8, 9, 10, 11, 50);
        assertBlockFilteredPositions(expectedValues, blockBuilder.build(), 7, 6, 6, 50, 11, 50);
    }

    @Test
    public void testCopyPositionsOfVariousLengths()
    {
        Random random = new Random(5527);
        // lengths around the sizes of the chunks that values are copied in
        for (int maxLength : new int[] {0, 12, 16, 17, 32, 33, 64, 65, 300}) {
            for (int nullPercent : new int[] {0, 10, 100}) {
                Slice[] values = new Slice[500];
                for (int i = 0; i < values.length; i++) {
                    if (random.nextInt(100) >= nullPercent) {
                        byte[] bytes = new byte[random.nextInt(maxLength + 1)];
                        random.nextBytes(bytes);
                        values[i] = Slices.wrappedBuffer(bytes);
                    }
                }
                VariableWidthBlock built = (VariableWidthBlock) createBlockBuilderWithValues(values).buildValueBlock();
                // a block with no bytes after its values, the same values in the middle of an array, and a region
                VariableWidthBlock compact = built.copyRegion(0, values.length);
                Slice padded = Slices.allocate(compact.getRawSlice().length() + 200);
                padded.setBytes(13, compact.getRawSlice());
                VariableWidthBlock inArray = new VariableWidthBlock(values.length, padded.slice(13, compact.getRawSlice().length()), compact.getRawOffsets(), Optional.ofNullable(compact.getRawValueIsValid()));

                assertCopyPositions(compact, values, random);
                assertCopyPositions(inArray, values, random);
                assertCopyPositions(inArray.getRegion(100, 300), copyOfRange(values, 100, 400), random);
            }
        }
    }

    private static void assertCopyPositions(VariableWidthBlock block, Slice[] values, Random random)
    {
        int positionCount = block.getPositionCount();
        int[] all = IntStream.range(0, positionCount).toArray();
        // positions in no order with repeats, a sparse and a dense selection in increasing order, and all positions
        int[] unordered = random.ints(400, 0, positionCount).toArray();
        int[] sparse = IntStream.range(0, positionCount).filter(_ -> random.nextInt(10) == 0).toArray();
        int[] dense = IntStream.range(0, positionCount).filter(_ -> random.nextInt(50) != 0).toArray();
        // the last positions, whose values are at the end of the array
        int[] last = {positionCount - 1, positionCount - 2, positionCount - 1};

        for (int[] positions : List.of(all, unordered, sparse, dense, last)) {
            // positions in the middle of an array
            int[] offsetPositions = new int[positions.length + 5];
            System.arraycopy(positions, 0, offsetPositions, 3, positions.length);
            VariableWidthBlock copy = block.copyPositions(offsetPositions, 3, positions.length);

            assertThat(copy.getPositionCount()).isEqualTo(positions.length);
            boolean hasNull = false;
            for (int i = 0; i < positions.length; i++) {
                Slice expected = values[positions[i]];
                assertThat(copy.isNull(i)).isEqualTo(expected == null);
                assertThat(copy.getSlice(i)).isEqualTo(expected == null ? EMPTY_SLICE : expected);
                hasNull |= expected == null;
            }
            assertThat(copy.mayHaveNull()).isEqualTo(hasNull);
            assertThat(copy.getRawSlice().length()).isEqualTo(copy.getRawOffsets()[positions.length]);
        }

        assertThatThrownBy(() -> block.copyPositions(new int[] {0, positionCount}, 0, 2)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> block.copyPositions(new int[] {-1}, 0, 1)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> block.copyPositions(new int[] {0}, 0, 2)).isInstanceOf(IndexOutOfBoundsException.class);
    }

    @Test
    public void testLazyBlockBuilderInitialization()
    {
        Slice[] expectedValues = createExpectedValues(100);
        BlockBuilder emptyBlockBuilder = new VariableWidthBlockBuilder(null, 0, 0);

        BlockBuilder blockBuilder = new VariableWidthBlockBuilder(null, expectedValues.length, 32 * expectedValues.length);
        assertThat(blockBuilder.getSizeInBytes()).isEqualTo(emptyBlockBuilder.getSizeInBytes());
        assertThat(blockBuilder.getRetainedSizeInBytes()).isEqualTo(emptyBlockBuilder.getRetainedSizeInBytes());

        writeValues(expectedValues, blockBuilder);
        assertThat(blockBuilder.getSizeInBytes() > emptyBlockBuilder.getSizeInBytes()).isTrue();
        assertThat(blockBuilder.getRetainedSizeInBytes() > emptyBlockBuilder.getRetainedSizeInBytes()).isTrue();

        blockBuilder = blockBuilder.newBlockBuilderLike(null);
        assertThat(blockBuilder.getSizeInBytes()).isEqualTo(emptyBlockBuilder.getSizeInBytes());
        assertThat(blockBuilder.getRetainedSizeInBytes()).isEqualTo(emptyBlockBuilder.getRetainedSizeInBytes());
    }

    @Test
    public void testGetSizeInBytes()
    {
        int numEntries = 1000;
        VarcharType unboundedVarcharType = createUnboundedVarcharType();
        VariableWidthBlockBuilder blockBuilder = new VariableWidthBlockBuilder(null, numEntries, 20 * numEntries);
        for (int i = 0; i < numEntries; i++) {
            unboundedVarcharType.writeString(blockBuilder, String.valueOf(ThreadLocalRandom.current().nextLong()));
        }
        Block block = blockBuilder.build();

        List<Block> splitQuarter = splitBlock(block, 4);
        long sizeInBytes = block.getSizeInBytes();
        long quarter1size = splitQuarter.get(0).getSizeInBytes();
        long quarter2size = splitQuarter.get(1).getSizeInBytes();
        long quarter3size = splitQuarter.get(2).getSizeInBytes();
        long quarter4size = splitQuarter.get(3).getSizeInBytes();
        double expectedQuarterSizeMin = sizeInBytes * 0.2;
        double expectedQuarterSizeMax = sizeInBytes * 0.3;
        assertThat(quarter1size > expectedQuarterSizeMin && quarter1size < expectedQuarterSizeMax)
                .describedAs(format("quarter1size is %s, should be between %s and %s", quarter1size, expectedQuarterSizeMin, expectedQuarterSizeMax))
                .isTrue();
        assertThat(quarter2size > expectedQuarterSizeMin && quarter2size < expectedQuarterSizeMax)
                .describedAs(format("quarter2size is %s, should be between %s and %s", quarter2size, expectedQuarterSizeMin, expectedQuarterSizeMax))
                .isTrue();
        assertThat(quarter3size > expectedQuarterSizeMin && quarter3size < expectedQuarterSizeMax)
                .describedAs(format("quarter3size is %s, should be between %s and %s", quarter3size, expectedQuarterSizeMin, expectedQuarterSizeMax))
                .isTrue();
        assertThat(quarter4size > expectedQuarterSizeMin && quarter4size < expectedQuarterSizeMax)
                .describedAs(format("quarter4size is %s, should be between %s and %s", quarter4size, expectedQuarterSizeMin, expectedQuarterSizeMax))
                .isTrue();
        assertThat(quarter1size + quarter2size + quarter3size + quarter4size).isEqualTo(sizeInBytes);
    }

    @Test
    public void testEstimatedDataSizeForStats()
    {
        Slice[] expectedValues = createExpectedValues(100);
        assertEstimatedDataSizeForStats(createBlockBuilderWithValues(expectedValues), expectedValues);
    }

    @Test
    public void testCompactBlock()
    {
        Slice compactSlice = createExpectedValue(16).copy();
        Slice incompactSlice = createExpectedValue(20).copy().slice(0, 16);
        int[] offsets = {0, 1, 1, 2, 4, 8, 16};
        long[] valueIsValid = {0b111101};

        testCompactBlock(new VariableWidthBlock(0, EMPTY_SLICE, new int[1], Optional.empty()));
        testCompactBlock(new VariableWidthBlock(6, compactSlice, offsets, Optional.of(valueIsValid)));

        testNotCompactBlock(new VariableWidthBlock(5, compactSlice, offsets, Optional.of(valueIsValid)));
        // underlying slice is not compact
        testNotCompactBlock(new VariableWidthBlock(6, incompactSlice, offsets, Optional.of(valueIsValid)));
    }

    @Test
    public void testValueMethods()
    {
        // empty values, values that share a prefix or are a prefix of another, and bytes that are negative as signed bytes
        Slice[] values = {
                EMPTY_SLICE,
                Slices.utf8Slice("a"),
                Slices.utf8Slice("ab"),
                Slices.utf8Slice("ab"),
                Slices.utf8Slice("b"),
                Slices.wrappedBuffer(new byte[] {'a', (byte) 0x80}),
                Slices.wrappedBuffer(new byte[] {(byte) 0xFF}),
                Slices.utf8Slice("a value that is longer than the others"),
                Slices.utf8Slice("a value that is longer than the rest"),
                EMPTY_SLICE,
        };
        VariableWidthBlock built = (VariableWidthBlock) createBlockBuilderWithValues(values).build();
        // the same values in the middle of an array, and a region that does not start at the first position
        Slice padded = Slices.allocate(built.getRawSlice().length() + 30);
        padded.setBytes(11, built.getRawSlice());
        VariableWidthBlock inArray = new VariableWidthBlock(values.length, padded.slice(11, built.getRawSlice().length()), built.getRawOffsets(), Optional.empty());
        VariableWidthBlock region = inArray.getRegion(1, values.length - 2);

        for (VariableWidthBlock left : List.of(built, inArray, region)) {
            for (VariableWidthBlock right : List.of(built, inArray, region)) {
                for (int leftPosition = 0; leftPosition < left.getPositionCount(); leftPosition++) {
                    Slice leftValue = left.getSlice(leftPosition);
                    for (int rightPosition = 0; rightPosition < right.getPositionCount(); rightPosition++) {
                        Slice rightValue = right.getSlice(rightPosition);
                        // the other value in an array of its own, after 3 other bytes
                        byte[] rightBytes = new byte[rightValue.length() + 5];
                        rightValue.getBytes(0, rightBytes, 3, rightValue.length());

                        assertThat(Integer.signum(left.compareValue(leftPosition, right, rightPosition))).isEqualTo(Integer.signum(leftValue.compareTo(rightValue)));
                        assertThat(Integer.signum(left.compareValue(leftPosition, rightBytes, 3, rightValue.length()))).isEqualTo(Integer.signum(leftValue.compareTo(rightValue)));
                        assertThat(left.valueEquals(leftPosition, right, rightPosition)).isEqualTo(leftValue.equals(rightValue));
                        assertThat(left.valueEquals(leftPosition, rightBytes, 3, rightValue.length())).isEqualTo(leftValue.equals(rightValue));
                    }

                    assertThat(left.valueHash(leftPosition)).isEqualTo(XxHash64.hash(leftValue));
                    byte[] target = new byte[leftValue.length() + 5];
                    left.copyValue(leftPosition, target, 3);
                    assertThat(Slices.wrappedBuffer(target, 3, leftValue.length())).isEqualTo(leftValue);
                    assertThat(target).startsWith(0, 0, 0).endsWith(0, 0);
                }
            }
        }

        for (int invalidPosition : new int[] {-1, region.getPositionCount()}) {
            assertThatThrownBy(() -> region.compareValue(invalidPosition, region, 0)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> region.compareValue(0, region, invalidPosition)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> region.valueEquals(invalidPosition, region, 0)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> region.valueEquals(0, region, invalidPosition)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> region.valueHash(invalidPosition)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> region.copyValue(invalidPosition, new byte[0], 0)).isInstanceOf(IllegalArgumentException.class);
        }
    }

    private void assertVariableWithValues(Slice[] expectedValues)
    {
        Block block = createBlockBuilderWithValues(expectedValues).build();
        assertBlock(block, expectedValues);
    }

    private static BlockBuilder createBlockBuilderWithValues(Slice[] expectedValues)
    {
        BlockBuilder blockBuilder = new VariableWidthBlockBuilder(null, expectedValues.length, 32 * expectedValues.length);
        return writeValues(expectedValues, blockBuilder);
    }

    private static BlockBuilder writeValues(Slice[] expectedValues, BlockBuilder blockBuilder)
    {
        for (Slice expectedValue : expectedValues) {
            if (expectedValue == null) {
                blockBuilder.appendNull();
            }
            else {
                ((VariableWidthBlockBuilder) blockBuilder).writeEntry(expectedValue);
            }
        }
        return blockBuilder;
    }

    @Override
    protected <T> void assertPositionValue(Block block, int position, T expectedValue)
    {
        if (expectedValue == null) {
            assertThat(block.isNull(position)).isTrue();
            return;
        }

        assertThat(block.isNull(position)).isFalse();
        assertThat(((VariableWidthBlock) block).getSlice(position)).isEqualTo(expectedValue);
    }
}
