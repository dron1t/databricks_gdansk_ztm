# Gdańsk Transport • PySpark i Delta Lake

Kurs na rzeczywistych danych. Zacznij na gałęzi `main` od lekcji 0. [Program](CURRICULUM.md) opisuje cele i warunki zaliczenia.

Źródłem jest **Zarząd Transportu Miejskiego w Gdańsku**, [Otwarte dane ZTM w Gdańsku](http://www.ztm.gda.pl/otwarty_ztm).
Zobacz [regulamin](https://ckan.multimediagdansk.pl/dataset/c24aa637-3619-4dc2-a171-a23eec8f2172/resource/09cafa1b-604b-4408-ac48-5720319b72b7/download/regulamin-korzystania-z-danych.pdf). Datę wytworzenia odczytaj z `lastUpdate` lub `generated` w źródle, a datę pozyskania z `fetched_at` w manifeście UTC. Przy ponownym użyciu podaj obie daty i źródło, sprawdź aktualność i opisz własne przekształcenia. Jeśli źródło pomija datę wytworzenia, sprawdź metadane w [katalogu CKAN](https://ckan.multimediagdansk.pl/dataset/c24aa637-3619-4dc2-a171-a23eec8f2172).

## Lekcja 0 · około 15 minut

Wymagane są Python 3.11–3.13, uv, JDK 21 i Git. Na macOS z Homebrew wykonaj poniższe polecenia w katalogu repozytorium. Jeśli masz już lokalny JDK 21 w `.jdk21`, pomiń instalację Javy i eksport zmiennej.

```sh
brew install uv
brew install --cask temurin@21
export JAVA_HOME=$(/usr/libexec/java_home -v21)
make setup
source .venv/bin/activate
ztm-collect once
make collect-bg
make start
pytest tests/lesson_00 --data-report
```

`make setup` pobiera biblioteki JVM do Ivy, włącza dodatki dev i pipelines oraz sprawdza zapis i odczyt Delta. Przy pierwszym uruchomieniu potrzebny jest internet. `make doctor` ponawia test. Przed kolejnymi lekcjami pytest sprawdza wersje Javy, Spark i Delta. Ostrzeżenie PySpark o pandas 3 dotyczy części funkcji pandas. Kurs korzysta z natywnych DataFrame Spark.

## Jak pracować

1. Wybierz `make lesson 1`. Otwórz `lessons/lesson_01/README.md`, następnie uruchom `pytest tests/lesson_01 --data-report`. Początkowy błąd `NotImplementedError` jest zamierzony.
2. Uzupełnij `solution.py` i moduł biblioteczny wskazany w zadaniu. Wywołuj `make hint 1` po kolejne wskazówki. `make answer 1` pokazuje różnicę między oryginalnym zadaniem i odpowiedzią.
3. Zapisz swoją pracę na osobnej gałęzi, np. `git switch -c moje-01`, potem zrób commit i przejdź do `make lesson 2`. Kolejne zadanie zawiera przykładowe rozwiązania wszystkich wcześniejszych lekcji. Powrót do kompletu odpowiedzi to `git switch course`.

Gałęzie i tagi są lokalne. Po sklonowaniu całej historii i tagów utwórz lokalną gałąź `course` z `origin/course`, a następnie wykonaj `python tools/lessonctl.py publish`. Polecenie przestawia gałęzie lekcji, dlatego zawsze zachowuj własne rozwiązania osobno. Po poprawce z autosquash narzędzie odtwarza też tagi z kolejności commitów. `verify` kontroluje zadania i wcześniejsze lekcje oraz kompletną odpowiedź w odłączonych worktree. `verify --quick` zatrzymuje się na pierwszym oczekiwanym błędzie zadania, sprawdza zbieranie testów na odpowiedziach i wykonuje cały zestaw na końcu kursu.

## Autorstwo kursu

Pniem kursu jest pojedyncza, liniowa gałąź `course`: jeden commit startowy, a potem dwa commity na lekcję (`lesson NN: task`, następnie `lesson NN: answer`). Gałęzie lekcji są wyłącznie wskaźnikami w ten pień, dlatego zmiana wczesnej lekcji nigdy nie wymaga przestawiania późniejszych.

`python tools/build_chain.py` odtwarza cały pień od nowa z rozwiązanego drzewa roboczego. Mapa `OWNERSHIP` przypisuje każdej lekcji moduły biblioteczne, których uczy. Commit zadania dostaje je z wyzerowanymi ciałami funkcji, czyli z zachowanymi sygnaturami, dekoratorami, docstringami i stałymi, więc moduł nadal się importuje, a pytest zbiera testy. Commit odpowiedzi wstawia pełną implementację i nigdy nie dotyka katalogu `tests`. Nieużywane po wyzerowaniu importy są usuwane, aby `ruff` przechodził także na gałęzi zadania.

Po przebudowie wykonaj `python tools/lessonctl.py publish`, które przestawia tagi i gałęzie, a potem `make verify`. Kolejność jest stała: edytuj drzewo robocze, przebuduj, opublikuj, zweryfikuj. Nie dokładaj commitów na szczyt `course` poza tym schematem, ponieważ `lessonctl lint` sprawdza temat i rodzica każdego commitu i odrzuci pień o innym kształcie.

## Kolektor

`make collect-bg` jedynie drukuje plist launchd dla profilu realtime. `make start` uruchamia dwa procesy w bieżącym koncie, bez instalowania agenta. Sprawdzaj je przez `make status`, zatrzymuj przez `make stop`. Logi i PID są w `logs/`. Po wylogowaniu lub ponownym uruchomieniu komputera sprawdź status. Podczas uśpienia dane nie napływają. Alternatywny tryb dla pojedynczej sesji to `mkdir -p logs && caffeinate -i ztm-collect loop --profile realtime >> logs/collector.log 2>&1 &`. Nie uruchamiaj dwóch kopii tego samego profilu.

Ustaw `ZTM_CONTACT` na publiczny URL projektu przed publicznym użyciem kolektora. Bez adresu User-Agent zawiera nazwę i wersję. `ZTM_DATA_ROOT` zmienia lokalizację całego jeziora. Przechowuj je poza Gitem. Zmiany konfiguracji wymagają ponownego uruchomienia procesów. Domyślne odpytywanie GPS odbywa się co 15 sekund, odjazdów co minutę, komunikatów co dwie, podsumowania co 30 minut. Profil daily rusza o 03:00 w strefie Europe/Warsaw, w poniedziałek pobiera również GTFS. Lista tras ogranicza zapytania do dwóch dni i maksymalnie 11 linii, z uwzględnieniem bieżącego indeksu. Zależnie od ruchu zbiór może rosnąć o kilka GB miesięcznie.

```sh
ztm-collect once --dry-run --max-requests-per-run 5
ztm-collect once --endpoints gps_positions,gps_positions_v1,departures
ztm-collect doctor
ztm-collect stats --since 7d
ztm-collect prune --keep-days 30 --keep-hourly-sample --dry-run
pytest -m network tests/contract
```

Przed usuwaniem sprawdź plan. Pominięcie `--dry-run` przy prune usuwa starsze pliki, w tym dzienne migawki. Manifest pozostaje dziennikiem historycznym. Rekordy `duplicate` i `not_modified` wskazują poprzedni plik. Testy sieciowe pobierają także większe eksporty. Braki danych zgłasza `--data-report`. Skorzystaj z pełnego wywołania `ztm-collect once` przed testami modeli.

## Databricks

Lekcje 16–19 wymagają osobnego CLI (`brew install databricks/tap/databricks`) i własnego środowiska Free Edition. Część 18A działa lokalnie. Dane do Volume wysyłaj z laptopa. Polecenie próbne to `ztm-collect upload --volume /Volumes/workspace/ztm_raw/landing --dry-run`. Instrukcje dotyczące profilu, grupy i magazynu SQL są w lekcji 16. Testy `pytest -m databricks` mogą przesyłać pliki, nadawać uprawnienia, zastępować tabele i wdrażać zasoby. Domyślnie są wyłączone. Zawsze wybierz przeznaczony do nauki workspace.
