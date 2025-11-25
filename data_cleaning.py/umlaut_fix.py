import csv

INPUT_FILE = "DWA_DL/static_data/publibike_stations_mini.csv"
OUTPUT_FILE = "publibike_stations_mini_cleaned.csv"
STATION_COL = ["name", "address"]  # change if your column has a different name

# Mapping umlauts to ASCII equivalents
UMLAUT_MAP = str.maketrans({
    "ä": "ae",
    "ö": "oe",
    "ü": "ue",
    "Ä": "Ae",
    "Ö": "Oe",
    "Ü": "Ue",
    "ß": "ss",
})

def fix_station_name(text: str) -> str:
    if text is None:
        return text

    # 1) Try to "un-mojibake" strings like SÃ¼d -> Süd
    # If this fails, just keep original text.
    try:
        text_fixed = text.encode("latin1").decode("utf-8")
    except UnicodeEncodeError:
        text_fixed = text

    # 2) Replace real umlauts with ae/oe/ue, etc.
    text_ascii = text_fixed.translate(UMLAUT_MAP)

    return text_ascii

def main():
    with open(INPUT_FILE, newline="", encoding="utf-8", errors="replace") as f_in, \
         open(OUTPUT_FILE, "w", newline="", encoding="utf-8") as f_out:

        reader = csv.DictReader(f_in)
        fieldnames = reader.fieldnames
        writer = csv.DictWriter(f_out, fieldnames=fieldnames)
        writer.writeheader()
        for row in reader:
            for col in STATION_COL:
                if col in row and row[col]:
                    row[col] = fix_station_name(row[col])
            writer.writerow(row)

if __name__ == "__main__":
    main()
