import dlt # data load tool. It is a popular open-source Python library built specifically for loading data from APIs/Python scripts into data warehouses like Snowflake.
# Normally, loading API data into Snowflake requires writing CREATE TABLE statements, mapping JSON data types to SQL types, managing connection cursors, and batching inserts. dlt automates all of that—you just feed it Python dictionaries, and it automatically infers the table schema, creates the table in FDA_DB.RAW, and loads the rows.
import requests
from datetime import datetime, timedelta

FDA_API_URL = "https://api.fda.gov/drug/event.json"

def get_latest_fda_update_date() -> str:
    """Fetches the last date the openFDA database was updated."""
    resp = requests.get(f"{FDA_API_URL}?limit=1", timeout=15)
    resp.raise_for_status() #if error status crash script and display error message. 
    meta = resp.json().get("meta", {}) #The openFDA API response dictionary has two top-level keys: "meta" (information about the database, like when it was last updated) and "results" (the actual drug reports).
    # meta['last_updated'] format is typically "YYYY-MM-DD". Chained functions run left to right. 
    last_updated = meta.get("last_updated")

    if not last_updated:
        raise ValueError("openFDA API response missing required 'meta.last_updated' field.")
    return meta.get("last_updated") # exits the entire function

def get_fda_events(limit: int = 100):
    """
    Fetches adverse events from the most recent 3-month window of the latest FDA release.
    """
    latest_update_str = get_latest_fda_update_date()
    end_dt = datetime.strptime(latest_update_str, "%Y-%m-%d")
    start_dt = end_dt - timedelta(days=90)

    start_date = start_dt.strftime("%Y%m%d")
    end_date = end_dt.strftime("%Y%m%d")

    params = {
        "search": f"receiptdate:[{start_date} TO {end_date}]",
        "sort": "receiptdate:desc",
        "limit": limit
    }

    print(f"Database last refreshed: {latest_update_str}")
    print(f"Fetching up to {limit} records received between {start_date} and {end_date}...")

    response = requests.get(FDA_API_URL, params=params, timeout=30)
    if response.status_code == 404:
        print("No records found for this date window.")
        return

    response.raise_for_status()
    data = response.json()
    results = data.get("results") or []
    print(f"Successfully retrieved {len(results)} records. Loading into Snowflake...")

    for event in results:
        patient = event.get("patient") or {}
        primary_source = event.get("primarysource") or {}

        reaction_list = patient.get("reaction") or []
        drug_list = patient.get("drug") or []

        reactions = [
            rx.get("reactionmeddrapt")
            for rx in reaction_list
            if isinstance(rx, dict) and rx.get("reactionmeddrapt") # 
        ]

        drugs = [
            d.get("medicinalproduct")
            for d in drug_list
            if isinstance(d, dict) and d.get("medicinalproduct")
        ]

        yield {
            "safety_report_id": str(event.get("safetyreportid")),
            "receipt_date": event.get("receiptdate"),
            "transmission_date": event.get("transmissiondate"),
            "qualification": primary_source.get("qualification"),
            "reporter_country": event.get("primarysourcecountry"),
            "patient_age": patient.get("patientonsetage"),
            "patient_sex": patient.get("patientsex"),
            "reported_drugs": ", ".join(drugs) if drugs else None,
            "adverse_reactions": "; ".join(reactions) if reactions else None,
            "is_serious": str(event.get("serious")) == "1",
            "caused_hospitalization": str(event.get("seriousnesshospitalization")) == "1",
            "caused_death": str(event.get("seriousnessdeath")) == "1",
            "life_threatening": str(event.get("seriousnesslifethreatening")) == "1",
            "raw_reactions_json": str(reactions),
            "raw_drugs_json": str(drugs),
        }

if __name__ == "__main__": # Only run this main execution block if I ran this file directly (python fda_pipeline.py), not if another script imported functions from it.
    pipeline = dlt.pipeline(
        pipeline_name="fda_dlt_pipeline",
        destination="snowflake",
        dataset_name="RAW",
    )


    load_info = pipeline.run(get_fda_events(limit=100))
    print(load_info)




#example for loop:
#reactions = []
#for rx in reaction_list:                                     # 1. Loop through each item
    #if isinstance(rx, dict) and rx.get("reactionmeddrapt"):  # 2. Check if valid
       # reactions.append(rx.get("reactionmeddrapt"))         # 3. Extract & save the value


#Example list comprehension
# reactions = [
    # rx.get("reactionmeddrapt")                               # 3. Extract & save the value
    # for rx in reaction_list                                  # 1. Loop through each item
    # if isinstance(rx, dict) and rx.get("reactionmeddrapt")   # 2. Check if valid
#]

#Why do a list comprehension 
# it's faster - In Python, a list comprehension runs its iteration and list-building internally in C bytecode (LIST_APPEND), avoiding the overhead of looking up and calling the Python .append() method on every single iteration of a standard for loop.
# readability - declares what the new list represents in one self-contained block, instead of initializing an empty list (reactions = []) and mutating it step-by-step with .append()
# use a for loop when it is more complicated and includes try/except, error handling, nested if/else statements 

# return (Buffet): The chef cooks all 100 plates of food first, stacks them on a massive table (taking up huge space in your computer's RAM), and only lets you eat once all 100 are finished.
#yield (Sushi Conveyor Belt): The chef makes one plate, puts it on the belt for dlt to take, and immediately starts making the next one. Only one plate is ever in memory at a time.
# if limit=100 to limit=500,000," a function using return would build a massive 500,000-item list in RAM and potentially crash GitHub Actions runner with an OutOfMemory error. Using yield, dlt streams those 500,000 rows smoothly in small batches without ever blowing up memory.
