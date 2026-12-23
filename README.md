# Hotel Bookings ELT Pipeline

This pipeline loads 119,390 hotel bookings into BigQuery and reshapes them into a star schema, so that questions about cancellations, prices and guests become simple queries. Data quality checks are placed before and after the transformation.

**Stack:** Airflow (Astro CLI) · Google Cloud Storage · BigQuery · dbt · Astronomer Cosmos · Soda · Docker

## The problem

The source is one wide file with 32 columns that mix guests, rooms, dates, agents and booking outcomes. It covers a city hotel and a resort hotel from 2015 to 2017 ([Hotel Booking Demand dataset](https://www.kaggle.com/datasets/jessemostipak/hotel-booking-demand)). A flat file like this is slow to explore, and it is easy to define the same metric two different ways.

## How it works

```mermaid
flowchart LR
    A[CSV] --> B[Cloud Storage]
    B --> C[BigQuery<br/>raw table]
    C --> D{Soda<br/>raw checks}
    D --> E[dbt models<br/>run by Cosmos]
    E --> F{Soda<br/>model checks}
```

One Airflow DAG uploads the file, creates the dataset, loads the raw table, checks it, builds six dbt models and checks those.

## Data model

One fact table, `fct_bookings`, is surrounded by five dimensions: date, guest, hotel room, booking details, and entity (the agent or company behind the booking).

![Star schema](star_schema.png)

*This is the original design. In the final models, `dim_hotel` became `dim_hotel_room`, and `dim_entity` stores the company and agent directly.*

## What the data shows

I calculated these from the CSV in this repository.

| Question | Finding |
| --- | --- |
| Do early bookings cancel more? | Yes. 51% of bookings made more than 90 days ahead were cancelled, against 19% of those made within 30 days. |
| Do returning guests cancel less? | Yes, 14.5% against 37.8% for new guests. They are only 3.2% of bookings. |
| When is the resort most expensive? | July to September, at an average daily rate of about 152. Its January to March average is about 55. |
| Is the city hotel as seasonal? | No. Its quarterly average stays between 88 and 118. |

For a hotel, that points to managing long-lead bookings more actively, for example with reminders or a reconfirmation step.

## Decisions worth explaining

- **Load first, transform in the warehouse.** The raw table stays untouched, so I can change the dbt models and rebuild without loading the file again.
- **One Airflow task per dbt model.** Cosmos turns each model into its own task. A failure points to the exact model, and I can retry only that one.
- **Check the raw data first.** Soda checks that the expected columns and types are there before any dbt model runs.
- **Hashed keys for the dimensions.** The source has no IDs for guests, rooms or booking types, so I generate keys from their attributes. The fact table builds the same keys, and a Soda check fails the run if any of them has no match.
- **State the raw types.** The load names every column's type instead of letting BigQuery guess, so a changed file fails at the door.

## Run it

You need Docker, the [Astro CLI](https://www.astronomer.io/docs/cli/overview), and a Google Cloud project with BigQuery and Cloud Storage.

```bash
git clone https://github.com/Liao993/Hotel-Bookings-ELT-Data-Transformation-with-GCP-bigQuery-Airflow-and-Astro.git
cd Hotel-Bookings-ELT-Data-Transformation-with-GCP-bigQuery-Airflow-and-Astro
```

1. Save your service account key as `include/gcp/service_account.json`. Do not commit it.
2. Put your own project ID in `profiles.yml`, `sources.yml` and the Soda `configuration.yml`, and your bucket name in `BUCKET` at the top of `dags/bookings.py`.
3. Load a `country` lookup table with `iso3` and `nicename` columns into the `bookings` dataset.
4. Run `astro dev start`, add a Google Cloud connection named `gcp` in Airflow, and trigger the `bookings` DAG.

## Testing

The dbt SQL was run on DuckDB with the full file, and every fact row found its match in all five dimensions. The Soda rules pass, apart from one deliberate warning about a single negative daily rate in the source. The DAG loads in Airflow. This version has not been re-run on BigQuery yet.

## Known limitation

- **Identical bookings are merged.** The source has no booking ID, so the fact table removes exact duplicates and holds about 86,400 rows.

---

Built by **Henry Liao**, data and analytics engineer. More projects on my [GitHub profile](https://github.com/Liao993), and I write about data and AI engineering on [Medium](https://medium.com/@lhungen).
