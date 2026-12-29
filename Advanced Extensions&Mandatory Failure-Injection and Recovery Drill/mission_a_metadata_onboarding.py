
import csv
import json
import os

CONFIG_FILE = "metadata_sources.json"


def create_sample_source_file(source):
    """Create sample input data only when source file is missing."""

    input_file = source["input_file"]
    sample_records = source.get("sample_records", [])

    os.makedirs(os.path.dirname(input_file), exist_ok=True)

    if os.path.exists(input_file):
        print(f"Source file already exists: {input_file}")
        return

    if not sample_records:
        print(f"No sample data provided for {source['source_name']}")
        return

    fieldnames = list(sample_records[0].keys())

    with open(input_file, "w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(sample_records)

    print(f"Sample source created: {input_file}")


def process_source(source):
    """Generic processing logic for every configured source."""

    source_name = source["source_name"]
    input_file = source["input_file"]
    output_file = source["output_file"]
    rename_columns = source.get("rename_columns", {})

    print(f"\nProcessing source: {source_name}")

    if not os.path.exists(input_file):
        print(f"ERROR: Input file not found: {input_file}")
        return

    with open(input_file, "r", newline="", encoding="utf-8") as file:
        reader = csv.DictReader(file)
        records = list(reader)

    # Generic column rename using metadata
    processed_records = []

    for record in records:
        transformed_record = record.copy()

        for old_column, new_column in rename_columns.items():
            if old_column in transformed_record:
                transformed_record[new_column] = (
                    transformed_record.pop(old_column)
                )

        processed_records.append(transformed_record)

    # Write processed records
    os.makedirs(os.path.dirname(output_file), exist_ok=True)

    if processed_records:
        fieldnames = list(processed_records[0].keys())

        with open(
            output_file, "w", newline="", encoding="utf-8"
        ) as file:
            writer = csv.DictWriter(file, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(processed_records)

    print("Input records:", len(records))
    print("Processed records:", len(processed_records))
    print("Output file:", output_file)
    print("Processing completed successfully.")


def main():
    print("ADF METADATA-DRIVEN ONBOARDING SIMULATION")

    with open(CONFIG_FILE, "r", encoding="utf-8") as file:
        metadata = json.load(file)

    sources = metadata["sources"]

    print("\nConfigured sources:")
    for source in sources:
        print("-", source["source_name"])

    # Create demo source files generically
    for source in sources:
        create_sample_source_file(source)

    # Process every source dynamically
    print("\n========== PIPELINE EXECUTION ==========")

    for source in sources:
        process_source(source)

    print("\n========== FINAL VALIDATION ==========")

    for source in sources:
        output_file = source["output_file"]

        with open(output_file, "r", newline="", encoding="utf-8") as file:
            output_records = list(csv.DictReader(file))

        print(
            f"{source['source_name']}: "
            f"{len(output_records)} records processed"
        )

        assert len(output_records) == len(source["sample_records"])

    print("\nVALIDATION PASSED")
    print("All sources were processed using metadata.")
    print("Payments source was onboarded through configuration.")
    print("No source-specific pipeline logic was added.")


if __name__ == "__main__":
    main()
