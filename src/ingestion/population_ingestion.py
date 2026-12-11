import json


POPULATION_URL = (
    "https://honolulu-api.datausa.io/tesseract/data.jsonrecords"
    "?cube=acs_yg_total_population_1"
    "&drilldowns=Year%2CNation"
    "&locale=en"
    "&measures=Population"
)


def validate_population(payload):
    document = json.loads(payload)
    records = document.get("data")

    if not isinstance(records, list) or not records:
        raise ValueError("Population API returned no records")

    expected = {"Nation ID", "Nation", "Year", "Population"}

    for record in records:
        if not expected.issubset(record):
            raise ValueError("Population API schema changed")

    total = document.get("page", {}).get("total")

    if total is not None and total != len(records):
        raise ValueError("Incomplete population API response")


class PopulationIngestion:
    def discover(self):
        return {"population.json": POPULATION_URL}
