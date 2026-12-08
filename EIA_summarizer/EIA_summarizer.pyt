# -*- coding: utf-8 -*-
import arcpy
import traceback
import pandas as pd
import numpy as np

class Toolbox(object):
    def __init__(self):
        self.label = "EIA summarizer"
        self.alias = "eia_summarizer"
        self.tools = [ProcessTableToEIA]
        self.eia_df = None
        self.desc_df = None

class ProcessTableToEIA(object):
    def __init__(self):
        self.label = "Process EIA"
        self.description = "Runs EIA summary on S123 results and outputs a new table"
        self.canRunInBackground = False


    def getParameterInfo(self):
        params = []

        # 0 - Input table or feature class
        p0 = arcpy.Parameter(
            displayName="Input Feature Class or Table",
            name="in_table",
            datatype=["GPTableView", "GPFeatureLayer"],
            parameterType="Required",
            direction="Input"
        )

        # 1 - Output table
        p1 = arcpy.Parameter(
            displayName="Output Table",
            name="out_table",
            datatype="DETable",
            parameterType="Required",
            direction="Output"
        )

        # 2 - Optional Excel output
        p2 = arcpy.Parameter(
            displayName="Optional Excel Output (.xlsx)",
            name="out_excel",
            datatype="DEFile",
            parameterType="Optional",
            direction="Output"
        )

        # Restrict to .xlsx
        p2.filter.list = ["xlsx"]

        params = [p0, p1, p2]
        return params

    def isLicensed(self):
        return True

    def updateParameters(self, parameters):
        return

    def updateMessages(self, parameters):
        return
    
    def loadInputTable(self, parameters):
        try:
            in_table = parameters[0].valueAsText
            arcpy.AddMessage("Reading input table...")

            # load fields in input table
            bad_types = ("Geometry", "OID", "Blob", "Raster", "Guid", "Date")

            fields = [f.name for f in arcpy.ListFields(in_table)
                    if f.type not in bad_types]

            arcpy.AddMessage(f"Using {len(fields)} fields")

            rows = []
            with arcpy.da.SearchCursor(in_table, fields) as cursor:
                for row in cursor:
                    rows.append(row)

            import pandas as pd
            self.eia_df = pd.DataFrame(rows, columns=fields)

            arcpy.AddMessage(f"Loaded {len(self.eia_df)} records.")

        except Exception as e:
            tb = traceback.format_exc()
            arcpy.AddError("Tool failed!")
            arcpy.AddError(tb)
            raise
    
    def loadEIADefinitions(self):
            # Read in EIA mapping dictionaries from external CSV
            input_dicts_path = "N:/Research/CNHP/SharedStorage/Clark/PyTools/EIA_DescriptionDictionary_edits.csv"
            self.desc_df = pd.read_csv(input_dicts_path)

    def summarizeEIA(self):
            # convert text to number
        mapping = {"A": 5, "B": 4, "C": 3, "D": 1}

        def convert_to_score(s):
            s = s.astype(str).str.strip()
            out = (
                s.str.startswith("C-").map({True: 2, False: pd.NA})
                .fillna(s.str[0].map(mapping))
            )
            # Return nullable integer column
            return out.astype("Int64")

        eia_cols = ['L1', 'L2', 'B1', 'B2', 'B3a', 'B3b',
                    'V1', 'V2', 'V3', 'V4herb', 'V4woody', 'V5', 'V6',
                    'H1_metrics', 'H2_Hydroperiod', 'H3Marsh', 'H3Playa', 'H3Riverine',
                    'S1_substrate', 'S2_surfacewater', 'S3_algalgrowth',
                    'd_size_rating_id', 'Z1Marsh', 'Z1Playa', 'Z1Riparian']

        self.eia_df[eia_cols] = self.eia_df[eia_cols].apply(convert_to_score)

        # Compress system-specific columns (only one per group has a value)
        def first_value(cols):
            return self.eia_df[cols].bfill(axis=1).iloc[:, 0]

        self.eia_df["H3"] = first_value(['H3Marsh', 'H3Playa', 'H3Riverine'])
        self.eia_df["V4"] = first_value(['V4herb', 'V4woody'])
        self.eia_df["Z1"] = first_value(['Z1Marsh', 'Z1Playa', 'Z1Riparian'])

        eia_cols_req = ['L1', 'L2', 'B1', 'B2', 'B3a', 'B3b',
                        'V1', 'V2', 'V3', 'V4',
                        'H1_metrics', 'H2_Hydroperiod', 'H3', 'S1_substrate']

        score_cols = ["land_score", "condition_score", "eia_score", "size_score", "eo_score"]

        # Size adjustment by rating (5=A, 4=B, 3=C, 2=C-, 1=D)
        SIZE_ADJUST = {5: 0.5, 4: 0.0, 3: -0.25, 2: 0.0, 1: -0.5}

        # Calculate Condition, Landscape, EIA Scores and Ranks
        def compute_scores(eia_row):
            # validate required data
            if eia_row[eia_cols_req].isna().any():
                return pd.Series(pd.NA, index=score_cols)

            ########### Calculate landscape score
            l = (eia_row['L1'] + eia_row['L2']) / 2
            b = np.sqrt(np.sqrt(eia_row['B1'] * eia_row['B2']) * ((eia_row['B3a'] + eia_row['B3b']) / 2))
            land_score = l * 0.33 + b * 0.67

            ####### calculate condition score
            # handle woody vs herb
            if pd.isna(eia_row['V5']) or pd.isna(eia_row['V6']):
                v = (eia_row['V1'] + eia_row['V2'] + eia_row['V3'] + eia_row['V4']) / 4
            else:
                # updated weights of V5/V6 to 0.5
                v = (eia_row['V1'] + eia_row['V2'] + eia_row['V3'] + eia_row['V4']
                     + 0.5 * eia_row['V5'] + 0.5 * eia_row['V6']) / 5

            h = (eia_row['H1_metrics'] + eia_row['H2_Hydroperiod'] + eia_row['H3']) / 3

            # handle water vs no water vs no algae
            if pd.isna(eia_row['S3_algalgrowth']):
                p = eia_row['S1_substrate']
            elif pd.isna(eia_row['S2_surfacewater']):
                p = (eia_row['S1_substrate'] + eia_row['S3_algalgrowth']) / 2
            else:
                p = (eia_row['S1_substrate'] + eia_row['S2_surfacewater'] + eia_row['S3_algalgrowth']) / 3

            condition_score = v * 0.55 + h * 0.35 + p * 0.10

            ####### calculate EIA score
            eia_score = land_score * 0.3 + condition_score * 0.7

            ####### calculate EO score
            # Use Z1 if it has a value, otherwise use the existing size rating
            size_score = eia_row['Z1'] if pd.notna(eia_row['Z1']) else eia_row['d_size_rating_id']

            if pd.isna(size_score):
                eo_score = pd.NA
            else:
                eo_score = min(eia_score + SIZE_ADJUST.get(int(size_score), 0), 5)

            return pd.Series([land_score, condition_score, eia_score, size_score, eo_score],
                             index=score_cols)

        # calculate scores (select by name so the columns can't get out of order)
        self.eia_df[score_cols] = self.eia_df.apply(compute_scores, axis=1)[score_cols]

        def scores_to_grades(score):
            if pd.isna(score):
                return pd.NA
            if score > 4.5:
                return 'A'
            if score > 3.5:
                return 'B'
            if score > 2.5:
                return 'C'
            return 'D'

        for col in score_cols:
            out_col = col.replace("_score", "_rank")
            self.eia_df[out_col] = self.eia_df[col].apply(scores_to_grades)

        ######################################
        # Modified from Bodie's 2024 script

        # Lookup tables: desc['L1A'], desc['V1'], desc['Z1Marsh'], ...
        desc = {
            field: dict(zip(g['EIA_Value'], g['Description']))
            for field, g in self.desc_df.groupby('Field')
        }

        def metric_text(metrics):
            """metrics = {field label: eia_df column}. Returns 'L1A: ...; L2: ...' per row."""
            parts = pd.concat(
                [f + ": " + self.eia_df[col].map(desc[f]).fillna('') for f, col in metrics.items()],
                axis=1,
            )
            return parts.agg('; '.join, axis=1)

        def score_text(score_col):
            return self.eia_df[score_col].map(lambda x: f"{x:.1f}" if pd.notna(x) else "")

        # Create Landscape Context description
        landscape_comm_cols = ['BufferComments', 'Landscapecomments']
        self.eia_df['landscape_context_comm'] = (
            self.eia_df[landscape_comm_cols]
            .apply(lambda r: ' '.join(r.dropna()), axis=1)
            .str.strip()
        )

        landscape_metrics = {'L1A': 'L1', 'L2': 'L2', 'B1': 'B1', 'B2': 'B2', 'B3': 'B3a', 'B4': 'B3b'}
        self.eia_df['landscape_context_auto'] = (
            "EIA Landscape Rank = " + self.eia_df['land_rank']
            + " (" + score_text('land_score') + "); Metrics: "
            + metric_text(landscape_metrics)
        )

        # Create Condition of EO description
        cond_comm_cols = [
            'VegetationCompositionComments',
            'VegetationStructureComments',
            'HydroperiodComments',
            'HydrologicConnectivityComments',
            'PhysiochemicalComments',
            'WaterSourceComments',
        ]
        self.eia_df['condition_EIAcomment'] = (
            self.eia_df[cond_comm_cols]
            .astype('string')
            .apply(lambda r: ' '.join(r.dropna().str.strip()), axis=1)
        )

        h1 = (
            self.eia_df['H1_sources']
            .astype('string')
            .str.replace('_', ' ', regex=False)
            .str.replace(r',\s*', ', ', regex=True)
            .str.strip()
            .fillna('')
        )
        self.eia_df['H1_sources'] = h1
        water_source = np.where(h1 != '', '; Water sources: ' + h1, '')

        condition_metrics = {
            'V1': 'V1', 'V2': 'V2', 'V3': 'V3', 'V4': 'V4', 'V5': 'V5', 'V6': 'V6',
            'H1': 'H1_metrics', 'H2': 'H2_Hydroperiod', 'H3': 'H3',
            'S1': 'S1_substrate', 'S2': 'S2_surfacewater', 'S3': 'S3_algalgrowth',
        }
        self.eia_df['condition_auto'] = (
            "EIA Condition Rank = " + self.eia_df['condition_rank']
            + " (" + score_text('condition_score') + "); Metrics: "
            + metric_text(condition_metrics)
            + water_source
        )

        # Create Size of EO description
        # Each Z1 column has its own lookup table; only one of the three has a value per row.
        z1_cols = ['Z1Marsh', 'Z1Playa', 'Z1Riparian']
        size_desc = (
            pd.concat([self.eia_df[c].map(desc[c]) for c in z1_cols], axis=1)
            .bfill(axis=1)
            .iloc[:, 0]
        )
        self.eia_df['size_auto'] = (
            "EIA rank specs used for " + self.eia_df['Zhydrologicsystem'].fillna('')
            + " systems: " + size_desc
        ).where(size_desc.notna())

    def execute(self, parameters, messages):
        try:
            self.loadInputTable(parameters)
            self.loadEIADefinitions()
            self.summarizeEIA()

            # save output
            out_table = parameters[1].valueAsText
            # Save the updated DataFrame to a new CSV file
            out_excel = parameters[2].valueAsText

            if out_excel not in [None, ""]:
                self.eia_df.to_excel(out_excel, index=False)
                print(f"EIA descriptions have been successfully written to {out_excel}")

            arcpy.AddMessage("Writing output table...")

            ## Replace pandas NA with None so ArcGIS accepts it
            # Replace missing values
            self.eia_df = self.eia_df.where(self.eia_df.notna(), None)

            # Cast numerics properly
            for col in self.eia_df.select_dtypes(include=["Int64", "float"]):
                self.eia_df[col] = self.eia_df[col].astype(float)

            # Cast object/string columns
            for col in self.eia_df.select_dtypes(include=["object", "string"]):
                self.eia_df[col] = self.eia_df[col].astype(str)
            
            # Convert to NumPy record array
            out_array = np.rec.fromrecords(self.eia_df.to_numpy(), names=list(self.eia_df.columns))
            # filter to necessary rows
            out_array = out_array[["globalid", "eo_rank", "eo_score", "land_rank", "land_score", "condition_rank", "condition_score", "size_rank",
                       "landscape_context_comm", "landscape_context_auto", "condition_EIAcomment", "condition_auto", "size_auto"]]
            
            # Delete output table if exists
            if arcpy.Exists(out_table):
                arcpy.management.Delete(out_table)

            # Write to GDB
            arcpy.da.NumPyArrayToTable(out_array, out_table)

            arcpy.AddMessage("Done!")

        except Exception as e:
            tb = traceback.format_exc()
            arcpy.AddError("Tool failed!")
            arcpy.AddError(tb)
            raise
