import argparse
import json
import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions

KPA_TO_PSI_DIVISOR = 6.895


def parse_json(msg_bytes):
    try:
        return json.loads(msg_bytes.decode("utf-8"))
    except Exception:
        return None


def is_valid(record):
    if not isinstance(record, dict):
        return False

    required = ["ID", "time", "profile_name",
                "temperature", "humidity", "pressure"]
    for k in required:
        if k not in record:
            return False

    # Filter: eliminate records with None in any measurement
    if record["temperature"] is None or record["humidity"] is None or record["pressure"] is None:
        return False

    try:
        float(record["temperature"])
        float(record["humidity"])
        float(record["pressure"])
    except Exception:
        return False

    return True


def convert_units(record):
    temp_c = float(record["temperature"])
    pres_kpa = float(record["pressure"])

    record["temperature_F"] = temp_c * 1.8 + 32.0
    record["pressure_psi"] = pres_kpa / KPA_TO_PSI_DIVISOR
    return record


def to_bytes(record):
    return json.dumps(record).encode("utf-8")


def run(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True,
                        help="projects/<PROJECT>/topics/<TOPIC>")
    parser.add_argument("--output", required=True,
                        help="projects/<PROJECT>/topics/<TOPIC>")
    known_args, pipeline_args = parser.parse_known_args(argv)

    options = PipelineOptions(pipeline_args)
    options.view_as(StandardOptions).streaming = True

    with beam.Pipeline(options=options) as p:
        (
            p
            | "ReadFromPubSub" >> beam.io.ReadFromPubSub(topic=known_args.input)
            | "ParseJSON" >> beam.Map(parse_json)
            | "FilterMissing" >> beam.Filter(is_valid)
            | "ConvertUnits" >> beam.Map(convert_units)
            | "ToBytes" >> beam.Map(to_bytes)
            | "WriteToPubSub" >> beam.io.WriteToPubSub(topic=known_args.output)
        )


if __name__ == "__main__":
    run()
