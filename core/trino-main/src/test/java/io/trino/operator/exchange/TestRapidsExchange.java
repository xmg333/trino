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
package io.trino.operator.exchange;

import io.trino.operator.BucketPartitionFunction;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.spi.type.TypeOperators;
import org.junit.jupiter.api.Test;

import java.util.List;

import static io.trino.operator.InterpretedHashGenerator.createChannelsHashGenerator;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.assertj.core.api.Assertions.assertThat;

class TestRapidsExchange
{
    @Test
    void testIntegralLocalHashOnly()
    {
        var generator = new LocalPartitionGenerator(
                createChannelsHashGenerator(List.of(BIGINT), new int[] {3}, new NullSafeHashCompiler(new TypeOperators())), 16);
        for (var type : List.of(INTEGER, BIGINT, DATE, createDecimalType(18, 2))) {
            assertThat(LocalExchange.localHashChannel(generator, List.of(3), List.of(type))).hasValue(3);
        }
        for (var type : List.of(DOUBLE, VARCHAR, createDecimalType(19, 2))) {
            assertThat(LocalExchange.localHashChannel(generator, List.of(3), List.of(type))).isEmpty();
        }
        assertThat(LocalExchange.localHashChannel(generator, List.of(1, 3), List.of(INTEGER, BIGINT))).isEmpty();
        assertThat(LocalExchange.localHashChannel(generator, List.of(), List.of())).isEmpty();
    }

    @Test
    void testConnectorBucketFunctionIsPreserved()
    {
        var function = new BucketPartitionFunction((_, _) -> 0, new int[] {1, 0});
        assertThat(LocalExchange.localHashChannel(function, List.of(0), List.of(BIGINT))).isEmpty();
    }
}
