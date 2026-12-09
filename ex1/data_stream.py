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


def main() -> None:
    print("=== Code Nexus - Data Stream ===\n")

    print("Initialize Data Stream...")
    stream = DataStream()
    proc_num = NumericProcessor()
    proc_text = TextProcessor()
    proc_log = LogProcessor()
    print("== DataStream statistics ==")
    stream.print_processors_stats()

    print("\nRegistering Numeric Processor\n")
    stream.register_processor(proc_num)
    batch = ['Hello world',
             [3.14, -1, 2.71],
             [{'log_level': 'WARNING',
               'log_message': 'Telnet access! Use ssh instead'},
              {'log_level': 'INFO',
               'log_message': 'User wil is connected'}],
             42,
             ['Hi', 'five']]
    print("Send first batch of data on stream:", batch)
    stream.process_stream(batch)
    print("== DataStream statistics ==")
    stream.print_processors_stats()

    print("\nRegistering other data processors")
    stream.register_processor(proc_text)
    stream.register_processor(proc_log)
    print("Send the same batch again")
    stream.process_stream(batch)
    print("== DataStream statistics ==")
    stream.print_processors_stats()

    nb_num = 3
    nb_text = 2
    nb_log = 1
    print("\nConsume some elements from the data processors: "
          f"Numeric {nb_num}, Text {nb_text}, Log {nb_log}")
    for nb, proc in [(nb_num, proc_num),
                     (nb_text, proc_text),
                     (nb_log, proc_log)]:
        for i in range(nb):
            proc.output()
    print("== DataStream statistics ==")
    stream.print_processors_stats()


if __name__ == "__main__":
    main()
