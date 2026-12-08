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


def main() -> None:
    print("=== Code Nexus - Data Processor ===")

    print("\nTesting Numeric Processor...")
    processor1 = NumericProcessor()
    print("Trying to validate input '42':", processor1.validate(42))
    print("Trying to validate input 'Hello':", processor1.validate("Hello"))
    print("Test invalid ingestion of string 'foo' without prior validation:")
    try:
        processor1.ingest("foo")
    except Exception as e:
        print("Got exception:", e)
    data: list[int | float] = [1, 2, 3, 4, 5]
    print("Processing data:", data)
    processor1.ingest(data)
    extract_range = 3
    print(f"Extracting {extract_range} values...")
    for i in range(extract_range):
        item = processor1.output()
        print(f"Numeric value {item[0]}:", item[1])

    print("\nTesting Text Processor...")
    processor2 = TextProcessor()
    print("Trying to validate input '42':", processor2.validate(42))
    data2: list[str] = ['Hello', 'Nexus', 'World']
    print("Processing data:", data2)
    processor2.ingest(data2)
    extract_range = 1
    print(f"Extracting {extract_range} value...")
    for i in range(extract_range):
        item = processor2.output()
        print(f"Text value {item[0]}:", item[1])

    print("\nTesting Log Processor...")
    processor3 = LogProcessor()
    print("Trying to validate input 'Hello':", processor3.validate("Hello"))
    data3: list[dict[str, str]] = [
        {'log_level': 'NOTICE', 'log_message': 'Connection to server'},
        {'log_level': 'ERROR', 'log_message': 'Unauthorized access!!'}]
    print("Processing data:", data3)
    processor3.ingest(data3)
    extract_range = 2
    print(f"Extracting {extract_range} values...")
    for i in range(extract_range):
        item = processor3.output()
        print(f"Log entry {item[0]}:", item[1])


if __name__ == "__main__":
    main()
