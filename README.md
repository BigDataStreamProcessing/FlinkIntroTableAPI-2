# HouseStats – Flink Niezawodność w praktyce

Projekt warsztatowy towarzyszący kursowi **BigData – Apache Flink: Niezawodność w praktyce**.

Aplikacja przetwarza strumień zdarzeń punktacji domów z Hogwartu,
wykorzystując Apache Flink 2.2.0 w wariantach Table API (Java) i Flink SQL.
Wyniki trafiają do MySQL. Stan aplikacji jest persystowany w MinIO.

Projekt stanowi kontynuację
[FlinkIntroTableAPI-1](https://github.com/BigDataStreamProcessing/FlinkIntroTableAPI-1).

---

## Wymagania

- Java 21
- Maven 3.8+
- IntelliJ IDEA
- Docker z uruchomionym środowiskiem
  [BigData26](https://github.com/BigDataKJCourses/BigData26)

---

## Uruchomienie środowiska

```bash
cd ~/BigData26
docker compose --profile kafka --profile flink up -d --scale flink-taskmanager=2
```

| Interfejs       | Adres                    |
|-----------------|--------------------------|
| Flink Web UI    | http://localhost:8081    |
| MinIO Console   | http://localhost:9001    |
| MySQL           | localhost:3306 / lab_db  |

---

## Pobranie projektu

```bash
cd ~/BigData26/shared_workspace
git clone https://github.com/BigDataStreamProcessing/FlinkIntroTableAPI-2.git
cd FlinkIntroTableAPI-2
```

---

## Budowanie

```bash
mvn clean package
```

Zbudowany JAR: `target/house-stats-flink-2.jar`

---

## Uruchamianie

### Z IntelliJ IDEA (lokalnie)

Włącz profil Maven `local` przed uruchomieniem:

1. Otwórz panel **Maven** (prawy pasek boczny)
2. Rozwiń **Profiles** i zaznacz `local`
3. Uruchom klasę `HouseStatsApp2` standardowo przez `Run`

### Na klastrze Flink

```bash
docker exec flink-jobmanager ./bin/flink run \
  --class org.example.flink.HouseStatsApp2 \
  /opt/workspace/FlinkIntroTableAPI-2/target/house-stats-flink-2.jar
```

---

## Schemat danych wejściowych

Temat Kafki: `kafka-input`, format: JSON

| Pole        | Typ    | Opis                          |
|-------------|--------|-------------------------------|
| `house`     | STRING | Nazwa domu (np. Gryffindor)   |
| `character` | STRING | Postać zdobywająca punkty     |
| `score`     | INT    | Liczba zdobytych punktów      |
| `ts`        | –      | Pobierany z metadanych Kafki  |

## Schemat danych wyjściowych

Tabela MySQL: `lab_db.house_stats`

| Kolumna        | Typ           | Opis                              |
|----------------|---------------|-----------------------------------|
| `house`        | VARCHAR(100)  | Nazwa domu                        |
| `how_many`     | BIGINT        | Liczba zdarzeń w oknie            |
| `sum_score`    | BIGINT        | Suma punktów w oknie              |
| `window_start` | TIMESTAMP(3)  | Początek okna                     |
| `window_end`   | TIMESTAMP(3)  | Koniec okna                       |

Klucz główny: `(house, window_start, window_end)`

---

## Struktura projektu
```
src/main/java/org/example/flink/
├── HouseStatsApp2.java      # Główna klasa aplikacji
└── model/
└── HouseEvent.java      # Model danych wejściowych
```

---

## Tematy warsztatu

- Ujście JDBC/MySQL z trybem upsert
- Brak wyzwalaczy w Table API i Flink SQL – przyczyny i obejścia
- Okno Cumulate jako wzorzec częstych emisji
- DataStream API – wyzwalacze i pełna kontrola emisji wyników
- Checkpointy z backendm MinIO (S3)
- Semantyka exactly-once end-to-end
- Savepoints – planowane zatrzymania i restart z zachowaniem stanu

---

*© 2026 Krzysztof Jankiewicz*