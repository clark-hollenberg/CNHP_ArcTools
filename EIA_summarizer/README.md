# EIA Summarizer for SNHS S123 Ecology Records

## How to use:

### Option 1:
1. Download EIA_summarizer.pyt and put in new folder in working directory for GIS
2. Open your existing SNHS ArcPro Project
3. Open Catalog Pane
4. Add Folder Connection to EIA_summarizer.pyt folder
5. Double click EIA_summarizer.pyt
6. Double click Process EIA
7. Select CNHP_Field_Observations_Form_2026/CNHP_Field_Observations_Form_2026 (filtered as desired) as input feature class
8. Enter optional excel file path if export is desired
9. Review generated Standalone Table
10. Join generated table to the original attribute table (with S123 data) based on GlobalID
11. Calculate fields to update Landscape and Condition Comments after review

### Option 2 (Advanced)
- Clone git repository to working GIS folder
- Allows for updates to EIA_summarizer when I create code modifications
