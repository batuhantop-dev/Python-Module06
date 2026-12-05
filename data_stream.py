from abc import ABC, abstractmethod
from typing import Any


class DataProcessor(ABC):
    """Common processing interface for every kind of data."""

    def __init__(self, name: str) -> None:
        self.name: str = name #processorun adı hata mesajında kullanılır
        self._storage: list[tuple[int, str]] = [] #_storage: saklanan parçaların kuyruğu. Her eleman (rank, metin) çifti.
        self._rank: int = 0 #imdiye kadar saklanan toplam parça sayısı. Hiç sıfırlanmaz, her yeni parçaya sıra numarası verir

    @abstractmethod
    def validate(self, data: Any) -> bool:
        """Tell whether the data can be ingested by this processor."""

    @abstractmethod
    def ingest(self, data: Any) -> None:
        """Process the data and store it internally."""

    def _store(self, value: str) -> None:
        self._storage.append((self._rank, value))
        self._rank += 1

    def output(self) -> tuple[int, str]:
        """Extract (and remove) the oldest stored piece of data."""
        if not self._storage:
            raise IndexError(f"{self.name}: no data left to output") #IndexError, bir listenin (ya da başka bir sıralı yapının) var olmayan bir sırasına erişmeye çalıştığında Python'un fırlattığı hatadır
        return self._storage.pop(0)#pop, bir listeden bir elemanı hem çıkarır hem de sana geri verir. Yani "al ve listeden sil" işlemi    x = liste.pop(0)     # ilk elemanı çıkarır.     x = liste.pop()      # son elemanı çıkarı

    def total_processed(self) -> int:
        return self._rank

    def remaining(self) -> int:
        return len(self._storage)


class NumericProcessor(DataProcessor):
    def __init__(self) -> None:
        super().__init__("Numeric Processor")

    @staticmethod
    def _is_number(item: Any) -> bool:
        return isinstance(item, (int, float)) and not isinstance(item, bool) #isinstance(değer, tip), "bu değer şu tipte mi?" diye sorar. Parantez içine birden fazla tip yazabilirsin (bir tuple), o zaman "bunlardan herhangi biri mi?" anlamına gelir

    def validate(self, data: Any) -> bool:
        if self._is_number(data):
            return True
        if isinstance(data, list) and len(data) > 0:
            return all(self._is_number(item) for item in data)
        return False

    def ingest(self, data: int | float | list[int | float]) -> None:
        if not self.validate(data):
            raise ValueError("Improper numeric data")
        items = data if isinstance(data, list) else [data]
        for item in items:
            self._store(str(item))


class TextProcessor(DataProcessor):
    def __init__(self) -> None:
        super().__init__("Text Processor")

    def validate(self, data: Any) -> bool:
        if isinstance(data, str):
            return True
        if isinstance(data, list) and len(data) > 0:
            return all(isinstance(item, str) for item in data)
        return False

    def ingest(self, data: str | list[str]) -> None:
        if not self.validate(data):
            raise ValueError("Improper text data")
        items = data if isinstance(data, list) else [data]
        for item in items:
            self._store(item)


class LogProcessor(DataProcessor):
    def __init__(self) -> None:
        super().__init__("Log Processor")

    @staticmethod
    def _is_log(item: Any) -> bool:
        return (
            isinstance(item, dict)
            and len(item) > 0
            and all(
                isinstance(key, str) and isinstance(value, str)
                for key, value in item.items()
            )
        )

    @staticmethod
    def _format_log(entry: dict[str, str]) -> str:
        if "log_level" in entry and "log_message" in entry:
            return f"{entry['log_level']}: {entry['log_message']}"
        return ", ".join(f"{key}: {value}" for key, value in entry.items())

    def validate(self, data: Any) -> bool:
        if self._is_log(data):
            return True
        if isinstance(data, list) and len(data) > 0:
            return all(self._is_log(item) for item in data)
        return False

    def ingest(self, data: dict[str, str] | list[dict[str, str]]) -> None:
        if not self.validate(data):
            raise ValueError("Improper log data")
        items = data if isinstance(data, list) else [data]
        for item in items:
            self._store(self._format_log(item))


class DataStream:
    """Route each element of a stream to a suitable registered processor."""

    def __init__(self) -> None:
        self._processors: list[DataProcessor] = []#_processors un liste olarak dataprocessorun alt sınıflarını tip olarak alabilir ama şuanda boş demek istiyor . polymorphism örneği dataprocessor ile alt sınıfına erişebiliyorum

    def register_processor(self, proc: DataProcessor) -> None:#sınıf ekleme işlemi yapar
        self._processors.append(proc) # dataprocessor sınıfını ve alt sınıflarını çağırır

    def process_stream(self, stream: list[Any]) -> None:# gelen karışık veriyi doğru yerlere götüren dağıtıcıdır
        for element in stream: # burda değer değer gezer
            handled = False # doğru olan sınıfdaki validate ve ingest çalıştırır dener 
            for proc in self._processors:# burda sınıf sınıf gezer doğru sınıfta breaka kadar çalışır
                if proc.validate(element):
                    try:
                        proc.ingest(element)
                        handled = True
                    except (ValueError, TypeError) as error:
                        print(f"DataStream error - {proc.name}: {error}")
                    break
            if not handled:
                print("DataStream error - "
                      f"Can't process element in stream: {element}")

    def print_processors_stats(self) -> None:#anlık durumun mesajını basar kaçtane kaldı falan
        print("== DataStream statistics ==")
        if not self._processors:#procesor boşsa mesaj ver 
            print("No processor found, no data")
            return
        for proc in self._processors: 
            print(f"{proc.name}: total {proc.total_processed()} items " # toplam kaç adet ver işlendiğini verir totalp.(veriler kuyruktan çekilse bile bu sayı hiç düşmez)
                  f"processed, remaining {proc.remaining()} on processor") # henüz tüketilmemiş kaç adet veri geldiğini gösterir


def consume(proc: DataProcessor, count: int) -> None:# istenen sayıda count veriyi çekip kuyruktan silen yardımcı test fonksiyonudur
    for _ in range(count):
        try:
            proc.output()
        except IndexError as error:
            print(f"Got exception: {error}")


def main() -> None:
    print("=== Code Nexus - Data Stream ===")

    print("\nInitialize Data Stream...")
    stream = DataStream()
    stream.print_processors_stats()

    print("\nRegistering Numeric Processor")
    numeric = NumericProcessor()
    stream.register_processor(numeric)

    batch: list[Any] = [
        "Hello world",
        [3.14, -1, 2.71],
        [
            {"log_level": "WARNING",
             "log_message": "Telnet access! Use ssh instead"},
            {"log_level": "INFO", "log_message": "User wil is connected"},
        ],
        42,
        ["Hi", "five"],
    ]
    print(f"\nSend first batch of data on stream: {batch}")
    stream.process_stream(batch)
    stream.print_processors_stats()

    print("\nRegistering other data processors")
    text = TextProcessor()
    log = LogProcessor()
    stream.register_processor(text)
    stream.register_processor(log)
    print("Send the same batch again")
    stream.process_stream(batch)
    stream.print_processors_stats()

    print("\nConsume some elements from the data processors: "
          "Numeric 3, Text 2, Log 1")
    consume(numeric, 3)
    consume(text, 2)
    consume(log, 1)
    stream.print_processors_stats()


if __name__ == "__main__":
    main()
