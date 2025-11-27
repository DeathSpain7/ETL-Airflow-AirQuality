# ETL Pipeline: Urban Air Quality Monitoring and Health Risk Assessment

This project implements a complete Extract, Transform, Load (ETL) pipeline using **Apache Airflow** to process synthetic air quality data and generate an interactive dashboard using **Looker Studio**. This fulfills the requirements of the project.

## 1. PHASE 1: Project Justification

### Problem Identified and Beneficiaries

**Air pollution ($\text{PM}_{2.5}$)** is a critical public health and social concern, as it directly impacts the quality of life and life expectancy in urban environments. The analysis of $\text{PM}_{2.5}$ data is crucial for identifying temporal (peak hours) and spatial (geographic hotspots) patterns, allowing authorities to make informed decisions regarding traffic regulations and the placement of sensitive infrastructure (like hospitals or schools). The primary **beneficiaries** of this project are **urban communities** whose health and quality of life can be improved significantly through data-driven, localized interventions.

## 2. PHASE 2: Apache Airflow ETL Pipeline Design

The ETL was implemented using an Airflow DAG (`air_quality_dag.py`) to process a synthetic dataset of 20,000 records from 5 monitoring stations.

| Component | Implementation Detail |
|---|---|
| **Extract** | Reads the synthetic raw data (`raw_air_quality_data.csv`). |
| **Transform** | **Cleaning:** Handles missing values (`fillna` with column mean) and standardizes formats (Station IDs to uppercase). **Aggregation:** Calculates the average hourly contamination (`avg_pm25_hourly`). |
| **Load** | Saves the cleaned and transformed dataset to a local CSV file (`final_air_quality_metrics.csv`). |
| **Scheduling** | Set to **`schedule='@daily'`**. |
| **Error Handling** | Implemented using Airflow's default configuration: **`retries=3`** on task failure. |
| **Scaling Consideration** | Uses **Chunk Processing** (pandas `chunksize=10000`) in the Transform task to efficiently handle large datasets without overwhelming memory. |
| **Failure Notifications** | Handled via Airflow's built-in **logging** system. |

## 3. PHASE 3: Dashboard Analysis and Impact

The dashboard, titled **Urban Air Quality Monitoring and Health Risk Assessment**, uses the final clean dataset to provide actionable insights.

### 3.1. Purpose of the Chosen Visualizations

1.  **Treemap ($\text{PM}_{2.5}$ Risk Hotspots):** We chose the Treemap using the **MAX** metric (or a risk-weighted metric) to visually highlight which stations (e.g., $\text{STATION\_04}$ and $\text{STATION\_01}$) experienced the **highest, most dangerous concentration levels**. This is superior to an average for prioritizing emergency action.
2.  **Bar Chart (Average Pollution per Hour):** This chart clearly displays the **temporal trend** across the 24 hours. This visualization is essential for determining **when** the traffic or industrial emissions peak.

### 3.2. Impact of the Insights

This dashboard empowers city officials to implement effective, targeted policies:

* **Mitigation Strategy (Temporal):** The data reveals consistent contamination spikes between **7 AM - 9 AM** and **5 PM - 8 PM**. This allows for the implementation of **selective, time-based traffic restrictions** during these specific hours, maximizing health benefits while minimizing social disruption.
* **Resource Allocation (Spatial):** The Treemap identifies geographic areas facing the greatest health risks ($\text{STATION\_04}$ and $\text{STATION\_01}$), enabling the focalization of resources, such as installing air filtration systems or placing new monitoring stations, where they are needed most.

## 4. Looker Studio Dashboard Link

You can view the interactive dashboard here:

**https://lookerstudio.google.com/reporting/62ab4f0a-1290-436a-b6b5-d18d914d8d5d**