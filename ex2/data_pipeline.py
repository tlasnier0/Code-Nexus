import abc
import typing


class DataProcessor(abc.ABC):
    def __init__(self) -> None:
        self.rank: int = 0
        self.queue: list[tuple[int, str]] = []

    @abc.abstractmethod
    def validate(self, data: typing.Any) -> bool:
        pass

    @abc.abstractmethod
    def ingest(self, data: typing.Any) -> None:
        pass

    def output(self) -> tuple[int, str]:
        return self.queue.pop(0)


class NumericProcessor(DataProcessor):
    def validate(self, data: typing.Any) -> bool:
        if isinstance(data, (int, float)):
            return True
        elif isinstance(data, list):
            return all(isinstance(item, (int, float)) for item in data)
        else:
            return False

    def ingest(self, data: int | float | list[int | float]) -> None:
        def ingest_one(data: int | float) -> None:
            self.queue.append((self.rank, str(data)))
            self.rank += 1
        if not self.validate(data):
            raise Exception("Improper numeric data")
        if isinstance(data, list):
            for item in data:
                ingest_one(item)
        else:
            ingest_one(data)


class TextProcessor(DataProcessor):
    def validate(self, data: typing.Any) -> bool:
        if isinstance(data, str):
            return True
        elif isinstance(data, list):
            return all(isinstance(item, str) for item in data)
        else:
            return False

    def ingest(self, data: str | list[str]) -> None:
        def ingest_one(data: str) -> None:
            self.queue.append((self.rank, data))
            self.rank += 1
        if not self.validate(data):
            raise Exception("Improper text data")
        if isinstance(data, list):
            for item in data:
                ingest_one(item)
        else:
            ingest_one(data)


class LogProcessor(DataProcessor):
    def validate(self, data: typing.Any) -> bool:
        if isinstance(data, dict):
            return ("log_level" in data and
                    "log_message" in data and
                    all(isinstance(key, str) and isinstance(value, str)
                        for key, value
                        in data.items()))
        elif isinstance(data, list):
            return all(isinstance(item, dict) and self.validate(item)
                       for item in data)
        else:
            return False

    def ingest(self, data: dict[str, str] | list[dict[str, str]]) -> None:
        def ingest_one(data: dict[str, str]) -> None:
            self.queue.append((self.rank,
                               f"{data['log_level']}: {data['log_message']}"))
            self.rank += 1
        if not self.validate(data):
            raise Exception("Improper log data")
        if isinstance(data, list):
            for item in data:
                ingest_one(item)
        else:
            ingest_one(data)


class ExportPlugin(typing.Protocol):
    def process_output(self, data: list[tuple[int, str]]) -> None:
        ...


class DataStream:
    def __init__(self) -> None:
        self.processors: list[DataProcessor] = []

    def register_processor(self, proc: DataProcessor) -> None:
        self.processors.append(proc)

    def process_stream(self, stream: list[typing.Any]) -> None:
        for data in stream:
            is_handled = False
            for proc in self.processors:
                if proc.validate(data):
                    proc.ingest(data)
                    is_handled = True
                    break
            if not is_handled:
                print("DataStream error - Can't process element in stream:",
                      data)

    def print_processors_stats(self) -> None:
        if len(self.processors) == 0:
            print("No processor found, no data")
            return
        for proc in self.processors:
            print(f"{type(proc).__name__.replace('Processor', ' Processor')}"
                  f": total {proc.rank} "
                  f"{'items' if proc.rank > 1 else 'item'} processed, "
                  f"remaining {len(proc.queue)} on processor")

    def output_pipeline(self, nb: int, plugin: ExportPlugin) -> None:
        output: list[tuple[int, str]] = []
        for proc in self.processors:
            for i in range(nb):
                if len(proc.queue) == 0:
                    break
                item = proc.output()
                output.append(item)
            plugin.process_output(output)
            output = []


class CSVExportPlugin:
    def process_output(self, data: list[tuple[int, str]]) -> None:
        print("CSV Output:")
        for i, item in enumerate(data):
            if i != len(data) - 1:
                print(f"{item[1]},", end="")
            else:
                print(item[1])


class JSONExportPlugin:
    def process_output(self, data: list[tuple[int, str]]) -> None:
        print("JSON Output:")
        print("{", end="")
        for i, item in enumerate(data):
            if i != len(data) - 1:
                print(f'"item_{item[0]}": "{item[1]}", ', end="")
            else:
                print(f'"item_{item[0]}": "{item[1]}"}}')


def main() -> None:
    print("=== Code Nexus - Data Pipeline ===\n")

    print("Initialize Data Stream...")
    stream = DataStream()
    proc_num = NumericProcessor()
    proc_text = TextProcessor()
    proc_log = LogProcessor()
    plugin_JSON = JSONExportPlugin()
    plugin_CSV = CSVExportPlugin()

    print("== DataStream statistics ==")
    stream.print_processors_stats()

    print("\nRegistering Processors\n")
    stream.register_processor(proc_num)
    stream.register_processor(proc_text)
    stream.register_processor(proc_log)

    batch = ['Hello world',
             [3.14, -1, 2.71],
             [{'log_level': 'WARNING',
               'log_message': 'Telnet access! Use ssh instead'},
              {'log_level': 'INFO',
               'log_message': 'User wil is connected'}],
             42,
             ['Hi', 'five']]
    print("Send first batch of data on stream:", batch, end="\n\n")
    stream.process_stream(batch)

    print("== DataStream statistics ==")
    stream.print_processors_stats()

    print("\nSend 3 processed data from each processor to a CSV plugin:")
    stream.output_pipeline(3, plugin_CSV)

    print("\n== DataStream statistics ==")
    stream.print_processors_stats()

    batch = [21,
             ['I love AI', 'LLMs are wonderful', 'Stay healthy'],
             [{'log_level': 'ERROR',
               'log_message': '500 server crash'},
              {'log_level': 'NOTICE',
               'log_message': 'Certificate expires in 10 days'}],
             [32, 42, 64, 84, 128, 168],
             'World hello']
    print("\nSend another batch of data:", batch)
    stream.process_stream(batch)

    print("== DataStream statistics ==")
    stream.print_processors_stats()

    print("\nSend 5 processed data from each processor to a JSON plugin:")
    stream.output_pipeline(5, plugin_JSON)

    print("\n== DataStream statistics ==")
    stream.print_processors_stats()


if __name__ == "__main__":
    main()
