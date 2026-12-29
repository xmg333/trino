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
package io.trino.operator;

import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.SourcePage;

import java.util.Optional;

import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;

// Only a source page returned unchanged by all connector wrappers can take the device path.
// A scoped lease keeps the decoded batch alive for one synchronous call to getOutput().
public final class RapidsScan
        implements AutoCloseable
{
    private static final ScopedValue<RapidsScan> CURRENT = ScopedValue.newInstance();

    private DevicePage batch;

    public interface DevicePage
            extends SourcePage, AutoCloseable
    {
        Optional<Page> process(RapidsPipeline plan);

        @Override
        void close();
    }

    public static boolean active()
    {
        return CURRENT.isBound();
    }

    public static <T extends DevicePage> T retain(T batch)
    {
        RapidsScan scan = CURRENT.get();
        if (scan.batch != null) {
            batch.close();
            throw new IllegalStateException("Only one GPU source page can be retained per scan");
        }
        scan.batch = batch;
        return batch;
    }

    public record Result(Page output, long inputBytes, int inputPositions) {}

    public static Result read(ConnectorPageSource source, RapidsPipeline.Factory pipeline, boolean strict)
    {
        try (var scan = new RapidsScan()) {
            SourcePage page = ScopedValue.where(CURRENT, scan).call(source::getNextSourcePage);
            if (page == null) {
                return new Result(null, 0, 0);
            }
            if (page == scan.batch) {
                var output = scan.batch.process(pipeline.pipeline());
                if (output.isPresent()) {
                    return new Result(output.orElseThrow(), page.getSizeInBytes(), page.getPositionCount());
                }
            }
            if (strict) {
                throw new TrinoException(NOT_SUPPORTED, "RAPIDS STRICT requires a compatible device scan");
            }
            Page input = page.getPage();
            return new Result(pipeline.operation().apply(input), input.getSizeInBytes(), input.getPositionCount());
        }
    }

    @Override
    public void close()
    {
        if (batch != null) {
            batch.close();
        }
    }
}
