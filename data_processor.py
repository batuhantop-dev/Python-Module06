from abc import ABC, abstractmethod
from typing import Any


class DataProcessor(ABC): # dışardsn gelen ham veriyi dönüştürme ve sıraya koyup dışarı aktarma kısaca işleme sınıfımızdır 
    """Common processing interface for every kind of data."""

    def __init__(self, name: str) -> None:
        self.name: str = name 
        self._storage: list[tuple[int, str]] = [] #depolama için 
        self._rank: int = 0 #verilerin kaç tane olduğunun tutuyo store her çağrıldığında bir artar 

    @abstractmethod
    def validate(self, data: Any) -> bool: #gelen veriyi kontrol etme
        """Tell whether the data can be ingested by this processor."""

    @abstractmethod
    def ingest(self, data: Any) -> None: 
        """Process the data and store it internally."""

    def _store(self, value: str) -> None:
        self._storage.append((self._rank, value)) #listenin sonuna tek bir öğr eklemek için kullanılır
        self._rank += 1 #

    def output(self) -> tuple[int, str]: #ilk giren ilk çıkar mantığıyla bir bir dışarı çıkarmak 
        """Extract (and remove) the oldest stored piece of data."""
        if not self._storage:
            raise IndexError(f"{self.name}: no data left to output")#indeks eror olmayan bir indekse erişmeye çalışmasından kaynaklanan bir hata
        return self._storage.pop(0)# pop en son hatayı siler ve son hatayı döndürür

    def total_processed(self) -> int:
        return self._rank # toplam işlem

    def remaining(self) -> int: #kalan işlem
        return len(self._storage)


class NumericProcessor(DataProcessor):# sadece sayısal verileri kabul edip sistemin ortak dili olan str e çevirerek kuyruğa alan uzman alt sınıf
    def __init__(self) -> None:
        super().__init__("Numeric Processor")

    @staticmethod # dışardan self ile birşey almasına ihtiyacı yoktur nesneye bağlı değildir
    def _is_number(item: Any) -> bool:# int veya float mı kontrol eder bool tipi de aslında int döndürdüğü için ayrıca değildir eklenir
        return isinstance(item, (int, float)) and not isinstance(item, bool) # bool olmasın kontrolü
# iiinstance gelen sayının (item) int mi float mı olup olmadığına bakar
    def validate(self, data: Any) -> bool: # gelen datayı işlenmeye uygun mu kontrol eder
        if self._is_number(data):
            return True
        if isinstance(data, list) and len(data) > 0:# data tek bir sayı değilse liste mi diye kontrol eder boş mu diye kontrol eder
            return all(self._is_number(item) for item in data)# len nesnenin uzunluğu ölçer
        return False #all(), yinelenebilir bir yapıdaki (liste, demet, küme vb.) tüm elemanlar doğru (True) ise True, en az biri yanlış (False) ise False döndüren yerleşik bir

    def ingest(self, data: int | float | list[int | float]) -> None:# güvenlikten geçirip parça parça klaydeder
        if not self.validate(data):
            raise ValueError("Improper numeric data")
        items = data if isinstance(data, list) else [data]# burda items eşitlemesi oluyor eğer data listeyse dataya eşitle değilse datanın [] haline eşitle
        for item in items:
            self._store(str(item))


class TextProcessor(DataProcessor): #TextProcessor, yalnızca metin (str) verilerini kabul edip parça parça kuyruğa alan uzman alt sınıftır.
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


class LogProcessor(DataProcessor):# sözlük dict şeklindeki erileri str ye çevirerek okunabilir str hale getiren yapı
    def __init__(self) -> None:
        super().__init__("Log Processor")

    @staticmethod
    def _is_log(item: Any) -> bool:# dict mi kontrol eder
        return (
            isinstance(item, dict)
            and len(item) > 0
            and all(
                isinstance(key, str) and isinstance(value, str)
                for key, value in item.items()#burda items dicteki her elemanı eleman değer şeklinde alır(tuple şeklinde) 
            )# eğer sadece item olsaydı valure değil anahtarları alırdı sadece alıurdı sadece
        )

    @staticmethod
    def _format_log(entry: dict[str, str]) -> str:# buna dönücez
        if "log_level" in entry and "log_message" in entry:
            return f"{entry['log_level']}: {entry['log_message']}"
        return ", ".join(f"{key}: {value}" for key, value in entry.items())

    def validate(self, data: Any) -> bool:
        if self._is_log(data):#tek bir dict ise kontrolü
            return True
        if isinstance(data, list) and len(data) > 0:# gelen dict ler liste mi olmuş o kontrolü
            return all(self._is_log(item) for item in data)# [{"log_level": "NOTICE", ...}, {"log_level": "ERROR", ...}]
        return False

    def ingest(self, data: dict[str, str] | list[dict[str, str]]) -> None:
        if not self.validate(data):
            raise ValueError("Improper log data")
        items = data if isinstance(data, list) else [data]
        for item in items:
            self._store(self._format_log(item))


def extract(proc: DataProcessor, count: int, label: str) -> None:#proc verinin hangi clasdan çekileceğini count kaç tane çekileceğini label hangi etiketle çekileceğini söyler
    plural = "value" if count == 1 else "values"
    print(f" Extracting {count} {plural}...")
    for _ in range(count):
        try:
            rank, value = proc.output()# dönen veri tuple şekline iki elemanlı bir değer çiftinde o yüğzden sırası ve değeri olarak iki şete eşitledik
            print(f" {label} {rank}: {value}")
        except IndexError as error:
            print(f" Got exception: {error}")


def main() -> None:
    print("=== Code Nexus - Data Processor ===")

    print("\nTesting Numeric Processor...")
    numeric = NumericProcessor()
    for value in [42, "Hello", [1, 2.5, -3], [1, "two"]]:
        print(f" Trying to validate input '{value}': "
              f"{numeric.validate(value)}")
    print(" Test invalid ingestion of string 'foo' without prior validation:")
    try:
        numeric.ingest("foo")
    except ValueError as error:
        print(f" Got exception: {error}")
    numeric_data: list[int | float] = [1, 2, 3, 4, 5]
    print(f" Processing data: {numeric_data}")
    numeric.ingest(numeric_data)
    extract(numeric, 3, "Numeric value")

    print("\nTesting Text Processor...")
    text = TextProcessor()
    for value in [42, "Hello", ["a", "b"], ["a", 1]]:
        print(f" Trying to validate input '{value}': {text.validate(value)}")
    text_data = ["Hello", "Nexus", "World"]
    print(f" Processing data: {text_data}")
    text.ingest(text_data)
    extract(text, 1, "Text value")

    print("\nTesting Log Processor...")
    log = LogProcessor()
    for value in ["Hello", {"log_level": "INFO", "log_message": "ok"},
                  {"log_level": 1}]:
        print(f" Trying to validate input '{value}': {log.validate(value)}")
    log_data = [
        {"log_level": "NOTICE", "log_message": "Connection to server"},
        {"log_level": "ERROR", "log_message": "Unauthorized access!!"},
    ]
    print(f" Processing data: {log_data}")
    log.ingest(log_data)
    extract(log, 2, "Log entry")


if __name__ == "__main__":
    main()


# Notlar
""" 
ingest veriyi içeri alır parçalar ve hepsini ayrı ayrı str ile hafızaya kaydeder neden
ortak output medonunu bopzmamamk hepsinde bir output olucak hepsine aynı şekil son terimi
çıkarcak ve döndürcek gibi

append normalde tek bir veri kabul eder _store de kullamdığımızda içinde iki tane veri var 
bu tuple demek oluyor ve listede tupllardan oluştuğu için aslında bir tuple ekliyor listeye

_is_number (başındaki alt çizgi): Bu metodun dışarıdan çağrılmak için değil,
yalnızca NumericProcessor sınıfının kendi içinde yardımcı olarak kullanılmak için
yazıldığını belirten Python yazım kuralıdır

EXTRACT
veri çekme ve ekrana yazfırma fonksiyonudur her clas için çalışır çünkü
kendisi dataprocess sınıfını parametre olarak aldığı için çok biçimlilik polymorphism e bir örnektir
çok biçimlilik sayesinde 3 tane alt sınıf içinde çalışabilir 

Parametreler: (proc, count, label): Verinin hangi işlemciden (proc) çekileceğini, 
kaç adet veri alınacağını (count) ve ekrana yazdırırken başına hangi etiketin ekleneceğini 
("Numeric value", "Log entry" vb.) belirler.

Çok Biçimlilik (Polymorphism) Nedir?
Kelime anlamıyla "tek arayüz, farklı davranışlar" demektir. Ortak bir ata sınıftan türeyen 
farklı sınıfların aynı isimli metotlara sahip olması,
ancak bu metot çağrıldığında her sınıfın kendi türüne özgü işi yapmasıdır



"""