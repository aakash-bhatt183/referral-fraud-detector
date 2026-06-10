import pandas as pd
import glob
import os

def profile_table(file_path):
    """Reads a CSV file and generates a profiling DataFrame for its columns."""
    # Read the CSV file
    df = pd.read_csv(file_path)
    table_name = os.path.basename(file_path)
    
    profiling_data = []
    total_rows = len(df)
    
    for col in df.columns:
        col_series = df[col]
        
        # 1. Base Metrics
        data_type = str(col_series.dtype)
        null_count = col_series.isnull().sum()
        percentage_populated = ((total_rows - null_count) / total_rows) * 100 if total_rows > 0 else 0
        distinct_count = col_series.nunique(dropna=True)
        
        # 2. Min, Max, and Length calculations
        # Safely calculate min/max, ignoring entirely null columns
        if not col_series.isnull().all():
            try:
                min_val = col_series.dropna().min()
                max_val = col_series.dropna().max()
            except TypeError:
                # Handle cases where mixed types prevent min/max calculation
                min_val = "N/A"
                max_val = "N/A"
        else:
            min_val = "N/A"
            max_val = "N/A"
            
        # Calculate max actual length for string objects
        max_length = "N/A"
        if data_type == 'object':
            max_length = col_series.dropna().astype(str).map(len).max()

        # 3. Append to our data list matching the required output structure
        profiling_data.append({
            'Table Name': table_name,
            'Column Name': col,
            'Data Type': data_type,
            'Max Actual Length': max_length,
            'Null Count': null_count,
            'Percentage Populated': round(percentage_populated, 2),
            'Distinct Value Count': distinct_count,
            'Minimum Value': min_val,
            'Maximum Value': max_val
        })
        
    return pd.DataFrame(profiling_data)

def main():
    print("Starting Data Profiling...")
    
    # Path to the folder where your 7 CSVs are stored
    # Make sure this points to your actual data folder
    csv_files = glob.glob('data/*.csv') 
    
    if not csv_files:
        print("Error: No CSV files found in the 'data' directory.")
        return

    all_profiles = []
    
    for file in csv_files:
        print(f"Profiling: {os.path.basename(file)}")
        profile_df = profile_table(file)
        all_profiles.append(profile_df)
        
    # Combine all individual table profiles into one master DataFrame
    master_profile_df = pd.concat(all_profiles, ignore_index=True)
    
    # Export the final report to an Excel file (requires openpyxl)
    output_filename = 'output/data_profiling_report.xlsx'
    master_profile_df.to_excel(output_filename, index=False)
    
    print(f"\nSuccess! Profiling complete. Report saved as '{output_filename}'.")

if __name__ == "__main__":
    main()