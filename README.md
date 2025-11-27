# ETL Pipeline: Urban Air Quality Monitoring and Health Risk Assessment

This project implements a complete Extract, Transform, Load (ETL) pipeline using **Apache Airflow** to process synthetic air quality data and generate an interactive dashboard using **Looker Studio**. This fulfills the requirements of the [Big Data / Data Engineering Course Name] project.

## 1. PHASE 1: Project Justification

### Problem Identified and Beneficiaries

**Air pollution ($\text{PM}_{2.5}$)** is a critical public health and social concern, as it directly impacts the quality of life and life expectancy in urban environments. The analysis of $\text{PM}_{2.5}$ data is crucial for identifying temporal (peak hours) and spatial (geographic hotspots) patterns, allowing authorities to make informed decisions regarding traffic regulations and the placement of sensitive infrastructure (like hospitals or schools). The primary **beneficiaries** of this project are **urban communities** whose health and quality of life can be improved significantly through data-driven, localized interventions.

## 2. PHASE 2: Apache Airflow ETL Pipeline Design

The ETL was implemented using an Airflow DAG (`air_quality_dag.py`) to process a synthetic dataset of 20,000 records from 5 monitoring stations.

| Component | Implementation Detail |
|---|---|
| **Extract** | Reads the synthetic raw data (`raw_air_quality_data.csv`) simulating external data download. |
| **Transform** | **Cleaning:** Handles missing values (fillna with column mean) and standardizes formats. **Aggregation:** Calculates the average hourly contamination (`avg_pm25_hourly`). |
| **Load** | Saves the cleaned and transformed dataset to a local CSV file (`final_air_quality_metrics.csv`). |
| **Scheduling** | Set to **`schedule='@daily'`**. |
| **Error Handling** | Implemented using Airflow's default configuration: **`retries=3`** on task failure. |
| **Scaling Consideration** | Uses **Chunk Processing** (pandas `chunksize=10000`) in the Transform task to handle large volumes of data without overwhelming memory. |
| **Failure Notifications** | Handled via Airflow's built-in **logging** system. |

## 3. PHASE 3: Dashboard Analysis and Impact

The dashboard, titled **Urban Air Quality Monitoring and Health Risk Assessment**, uses the final clean dataset to provide actionable insights.

### 3.1. Purpose of the Chosen Visualizations

1.  **Treemap (PM2.5 Risk Hotspots):** We chose the Treemap using the **Maximum Recorded Concentration** as the metric. This visualization quickly highlights the highest-risk areas for immediate intervention.
2.  **Bar Chart (Average Pollution per Hour):** This chart clearly displays the **temporal trend** of contamination (ordered 0-23). It is crucial for identifying morning and evening peaks.

### 3.2. Impact of the Insights

This dashboard empowers city officials to implement effective, targeted policies:

* **Focalización Geográfica (New Insight):** The data clearly identifies **STATION\_04** (Max: 62.6) as the highest-risk area, followed by **STATION\_02** (Max: 51.1). This directs resource allocation (new sensors, air filtration) to these specific geographic hotspots.
* **Intervención Temporal:** The analysis confirms contamination spikes consistently occur between **7 AM - 9 AM** and **5 PM - 8 PM**. This enables the implementation of **selective, time-based traffic restrictions** during these specific hours, maximizing the health benefit.

## 4. Looker Studio Dashboard Link

You can view the interactive dashboard here:

**https://lookerstudio.google.com/reporting/62ab4f0a-1290-436a-b6b5-d18d914d8d5d**