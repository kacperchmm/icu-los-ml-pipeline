# ICU Length of Stay Prediction Pipeline

## Requirements
To be able to run check the file requirements.txt and install missing pip packages.

## Data to be imported
Due to big size of data needed to perform operation to train the model, you should download data from this [website](https://www.dcc.fc.up.pt/~ines/MIMIC-III/) and move to the $./data/$ directory

```
ICUSTAYS.csv.gz
CHARTEVENTS.csv.gz
OUTPUTEVENTS.csv.gz
PRESCRIPTIONS.csv.gz
DIAGNOSES_ICD.csv.gz
PROCEDUREEVENTS_MV.csv.gz
```

## Project structure
```
.
├── README.md
├── requirements.txt
├── src
│   ├── model.py
│   └── visualization
│       ├── patient_visualize.py
│       └── visualize_all_data.py
├── data
│   ├── CHARTEVENTS.csv.gz
│   ├── DIAGNOSES_ICD.csv.gz
│   ├── ICUSTAYS.csv.gz
│   ├── OUTPUTEVENTS.csv.gz
│   ├── PRESCRIPTIONS.csv.gz
│   ├── PROCEDUREEVENTS_MV.csv.gz

// Files that will be created after running model
.
├── log
│   └── pipeline_timing.log
├── beam_output
│   ├── aggregated_chartevents.csv
│   ├── aggregated_outputevents.csv
│   └── aggregated_procedures.csv
├── output
│   ├── metrics.txt
│   ├── model
|   └── test_predictions
```

Explanation of each directory:
 - **src** - contains all source code files,
 - **log** - directory for saving logs from running a pipeline as well as timer of each executed part,
 - **data** - contains all data needed to train model,
 - **output** - here final trained model, error values, data for visualization will be saved,
 - **beam_output** - this directory is made for a aggregated data made by beam pipeline.

## Executing source code files

### Model Learning

To run a full machine learning pipeline, simple run ```python src/model.py```.

### Visualization
#### Single patient visualization

For a first task which was statistical analysis and visualization of data for each patient I create a file ```patient_visualize.py``` that uses a aggregated data from file ```model.py``` to analyze single patient. This program takes one argument **--patient_id** which value corresponds to the id of patient, then the graph will show the average of all recorded measurements for a specific clinical item during a patient's ICU stay.

#### Model prediction chart

To visualize correctness of the prediction of the trained model run ```visualize_all_data.py``` which has three parameters allows to see results for patients who stayed number of days or display all of the predictions:
- **--output_dir** - path to the saved predictions,
- **--upper_filter** - number of maximum LOS of the patient,
- **--lower_filter** - numer of minimum LOS of the patient.


