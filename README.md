# Springer Capital - Referral Program Data Pipeline

## Project Overview
This project is a data engineering pipeline built for Springer Capital's referral program. The objective is to process raw referral data from multiple sources, clean it, handle timezone conversions, and implement strict business logic to identify and flag potentially fraudulent referral rewards. 

The core pipeline is built using **PySpark** for scalable data processing and a secondary Python script uses **Pandas** to generate a comprehensive data profiling report. The project is fully containerized using **Docker**.

---

## Setup Instructions

To set up this project on your local machine, please follow these steps.

### 1. Prerequisites
Before running the project, ensure you have the following installed on your system:
* **Docker Desktop:** Must be installed and running to build and execute the containerized pipeline.
* **Python 3.9+:** (Optional) Required only if you wish to run the python scripts locally outside of the Docker container.

### 2. Directory Structure Setup
Your project directory must be structured exactly as follows for the scripts and Docker container to locate the files:

```text
<your_project_folder>/
│
├── referral_script.py          # Main PySpark pipeline for data processing & fraud detection
├── profiler.py             # Pandas script for initial data profiling
├── Dockerfile              # Docker container build instructions
├── requirements.txt        # Python library dependencies
├── README.md               # Project documentation
├── Data_Dictionary.xlsx    # Business user documentation for the output report
│
├── data/                   # (CREATE THIS FOLDER) Place all 7 raw CSV files here
│   ├── user_referrals.csv  
│   ├── lead_log.csv
│   ├── paid_transactions.csv
│   ├── referral_rewards.csv
│   ├── user_logs.csv
│   ├── user_referral_logs.csv
│   └── user_referral_statuses.csv
│
└── output/                 # (CREATE THIS FOLDER) Generated reports will be saved here
```

### 3. Local Environment Setup (For Data Profiling)
If you are running the `profiler.py` script locally, it is recommended to use a virtual environment:
```bash
# Navigate to the project root
cd path/to/<your_project_folder>

# Create and activate a virtual environment
python -m venv venv
source venv/bin/activate  # On Windows use: venv\Scripts\activate

# Install required profiling libraries
pip install pandas openpyxl
```

---

## Usage Details

### Phase 1: Data Profiling
To generate the initial profiling report (which calculates null counts, distinct values, mins, and maxes for all source tables):

1. Open your terminal in the root of your project folder.
2. Run the profiling script:
   ```bash
   python profiler.py
   ```
3. **Expected Output:** A file named `data_profiling_report.xlsx` will be generated inside your `output/` folder.

### Phase 2: Running via Docker
The Dockerfile handles all environment setups and dependencies automatically.

**Step 1: Build the Docker Image**
Ensure Docker Desktop is running, then execute the following command in your terminal from the project root:
```bash
docker build -t referral-fraud-detector .
```

**Step 2: Execute the Container and Export the Report**
The project requirements specify that the final report must be exported to the host machine. We achieve this using a Docker Volume Mount (`-v`), which links your local `output` folder to the container's output directory. 

Run the appropriate command for your operating system:

* **For Mac / Linux:**
  ```bash
  docker run -v $(pwd)/output:/app/output referral-fraud-detector
  ```

* **For Windows (Command Prompt):**
  ```bash
  docker run -v "%cd%\output:/app/output" referral-fraud-detector
  ```

* **For Windows (PowerShell):**
  ```bash
  docker run -v "${PWD}\output:/app/output" referral-fraud-detector
  ```

**Step 3: Access the Final Results**
Once the container finishes running, the pipeline is complete. 
* **Expected Output:** 2 files named `referral_fraud_report.csv` and `data_profiling_report.xlsx` will be securely saved in your local `output/` folder.

---

## Business Documentation
For non-technical business users (e.g., Marketing Managers), please refer to the `Data_Dictionary.xlsx` file included in this repository. It contains business-friendly descriptions, data types, and usage constraints for every column generated in the final output report, specifically highlighting the `is_business_logic_valid` fraud detection flag.
