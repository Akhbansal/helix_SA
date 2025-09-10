#!/usr/bin/python3
#
##
# This python script requires python version 2.7.x or greater.
# This script will take the csv input file patients' cohorts+treatments and create the processed csv file.
# This script requires two parameters as follows:
#   1 - The name of the input csv(patients' cohorts+treatments) file (the path may be included)
#   2 - The name of the target to save processed.csv file
#   3 - The path of the out-bound files
#
#  Usage: CancerTreatmentRulesEngine.py [path]input_filename [path]output_filename [path of outbound files]
#
#  Maintenance:
#  Create/Updated Date |    By                  |  Description
#  07/28/2020          |    Shivaji Punukollu   |  Initial Version
#



import csv
import sys
from datetime import datetime

NL = "\n"
DATE_FORMAT = '%Y-%m-%d %H:%M:%S'
BACKWARD='BACKWORD'
FORWARD='FORWARD'
PATHOLOGY='PATHOLOGY'
class CohortTreatment:
    def __init__(self, row):
        if row is None:
            self.mrn = ''
            self.cohortId = ''
            self.treatmenType = -1
            self.caseName = ''
            self.serviceDateStr = ''
            self.serviceDate=None
            self.service = None
            self.Bucket = None
            self.firstTreatDate = None
            self.lastTreatDate = None
            self.endDate= None
            self.inDOD = None
            self.activeFlag = None
            self.FirstTreatTypeKey = None
            self.LastTreatTypeKey = None
            self.calcFirstTreatDate = None
            self.calcLastTreatDate = None
            self.overlapFlag = None
        else:
            print(row)
            self.mrn = row[0]
            self.cohortId = row[1]
            self.treatmenType = row[2]
            self.caseName = row[3]
            self.serviceDateStr = row[4]
            self.serviceDate = datetime.strptime(self.serviceDateStr, DATE_FORMAT)
            self.service = row[5]
            self.Bucket = row[6]
            self.firstTreatDate = row[7]
            self.lastTreatDate = row[8]
            self.endDate = row[9]
            self.inDOD = row[10]
            self.activeFlag = row[11]
            self.firstTreatTypeKey = row[12]
            self.lastTreatTypeKey = row[13]
            self.overlapFlag=row[14]
            self.calcFirstTreatDate = row[7]
            self.calcLastTreatDate = row[8]
            self.calcFirstTreatTypeKey = row[12]
            self.calcLastTreatTypeKey = row[13]
        if self.treatmenType=='1':
            self.assigned=PATHOLOGY
        else:
            self.assigned = 'IGNORE'

    def setFirstTreamentDate(self, firstTreatment):
        self.firstTreatDate=firstTreatment

    def setLastTreamentDate(self, lastTreatment):
        self.lastTreatDate=lastTreatment

    def __str__(self):
        return f'{self.mrn},{self.cohortId},{self.treatmenType},{self.caseName},{self.serviceDate},{self.service},{self.Bucket},{self.firstTreatDate},{self.lastTreatDate},{self.endDate},{self.inDOD},{self.activeFlag},{self.firstTreatTypeKey},{self.lastTreatTypeKey},{self.overlapFlag},{self.calcFirstTreatDate},{self.calcLastTreatDate},{self.calcFirstTreatTypeKey},{self.calcLastTreatTypeKey},{self.assigned}'


class CreateFile:
    def __init__(self, name):
        self.lfile=open(name, "w")

    def write(self, str):
        self.lfile.write(str)

    def writeNL(self, str):
        self.lfile.write(str + NL)

    def close(self):
        self.lfile.close()

# *****************************************************************************************************************************
#  This method it to create the target file from the list.
#  method name: CreateFileFromList
#  Parameters :
#               cohorts - Cohort list
#               targetFile - Target file.
# *****************************************************************************************************************************


def create_file_from_list(cohorts, targetFile):
    # tfile = CreateFile(targetFile)
    # tfile.writeNL('mrn,cohortId,treatmenType,caseName,serviceDate,service,Bucket,firstTreatDate,lastTreatDate,endDate,inDOD,activeFlag,firstTreatTypeKey,lastTreatTypeKey,overlapFlag,calcFirstTreatDate,calcLastTreatDate,calcFirstTreatTypeKey,calcLastTreatTypeKey,assigned')

    columns = 'mrn,cohortId,treatmenType,caseName,serviceDate,service,Bucket,firstTreatDate,lastTreatDate,endDate,inDOD,activeFlag,firstTreatTypeKey,lastTreatTypeKey,overlapFlag,calcFirstTreatDate,calcLastTreatDate,calcFirstTreatTypeKey,calcLastTreatTypeKey,assigned'
    df = pd.DataFrame(cohorts, columns=columns)
    return df

# *****************************************************************************************************************************
#  This method it to check the overlap pathology results and
#  method name: backwardProcessCohorts
#  Parameters :
#               cohorts - Cohort list
# *****************************************************************************************************************************


def process_overlap(cohorts):
    i = 0
    preCT = CohortTreatment(None)
    cohort_idxs=[]
    is_assigned = False
    for ct in cohorts:
        if ct.mrn!=preCT.mrn and i > 0:
            if len(cohort_idxs) > 1 and is_assigned is True:
                address_overlap_dates(cohort_idxs, cohorts)
            cohort_idxs=[]
            is_assigned = False

        if ct.treatmenType=='1' and ct.overlapFlag=='Y':
            is_assigned = True
            cohort_idxs.append(i)
        preCT=ct
        i += 1
    if len(cohort_idxs)>1:
            address_overlap_dates(cohort_idxs, cohorts)
    return None


def address_overlap_dates(cohort_idxs, cohorts):
    last_treatment = ''
    first_treatment = ''
    last_treat_type = -1
    first_treat_type = -1

    for j in cohort_idxs:
        if first_treatment == '' or cohorts[j].calcFirstTreatDate < first_treatment:
            first_treatment=cohorts[j].calcFirstTreatDate
            first_treat_type=cohorts[j].calcFirstTreatTypeKey
        if last_treatment == '' or cohorts[j].calcLastTreatDate > last_treatment:
            last_treatment=cohorts[j].calcLastTreatDate
            last_treat_type=cohorts[j].calcLastTreatTypeKey

    for i in cohort_idxs:
        cohorts[i].calcLastTreatDate = last_treatment
        cohorts[i].calcLastTreatTypeKey = last_treat_type
        cohorts[i].calcFirstTreatDate = first_treatment
        cohorts[i].calcFirstTreatTypeKey = first_treat_type


# *****************************************************************************************************************************
#  This method it to check the treatments for a given pathology result and identify the first and last treatment dates.
#  method name: backwardProcessCohorts
#  Parameters :
#               cohorts - Cohort list
# *****************************************************************************************************************************

def backward_process_cohorts(cohorts):
    i = len(cohorts)-1
    preCT = CohortTreatment(None)
    preServiceDt = datetime.strptime('2017-08-02 00:00:00', DATE_FORMAT)
    preCohortId=''
    cohortIdx=-1
    first = True
    lessThan_30_days = True
    while i>0:
        ct = cohorts[i]
        if ct.mrn == preCT.mrn:
            if lessThan_30_days is True:
                if ct.cohortId == '' and ct.treatmenType=='2':
                    if cohorts[cohortIdx].caseName == ct.caseName:
                        if first is True:
                            cohorts[cohortIdx].calcFirstTreatDate = ct.serviceDateStr
                            cohorts[cohortIdx].calcFirstTreatTypeKey=ct.treatmenType
                            if cohorts[cohortIdx].assigned != FORWARD:
                                cohorts[cohortIdx].calcLastTreatDate = ct.serviceDateStr
                                cohorts[cohortIdx].calcLastTreatTypeKey = ct.treatmenType
                            first = False
                        elif cohorts[cohortIdx].assigned != FORWARD:
                            cohorts[cohortIdx].calcFirstTreatDate = ct.serviceDateStr
                            cohorts[cohortIdx].calcFirstTreatTypeKey = ct.treatmenType
                        cohorts[cohortIdx].assigned = BACKWARD
                        ct.assigned = BACKWARD
                        lessThan_30_days = False
                    ct.cohortId = preCohortId
                else:
                    preCohortId = ''
        else:
            preCohortId = ''
        # print(ct)
        if ct.mrn != preCT.mrn:
            preCohortId = ''
            first = False
            cohortIdx = -1
            lessThan_30_days = False
        preCT = ct;
        if ct.treatmenType == '1':
            preCohortId = ct.cohortId
            preServiceDt= ct.serviceDate
            first = True
            cohortIdx = i
            lessThan_30_days = True
        i-=1

# *****************************************************************************************************************************
# Read the cohort and corresponding treatments from the csv file and find the first and last treatments
# also get the their corresponding treatment types and attach them to the Pathology results.
# Also process invokes
#   backwardProcessCohorts
#   Overlap cohorts process
#   Print the data to a file
# *****************************************************************************************************************************


def process_cancer_center(source_table, targetFile, session):
    line_count = 0
    strDate = datetime.today().strftime('%Y_%m_%d_%H_%M')
    # logf = CreateFile(sourceFile.split(".")[0]+"_"+strDate+".log")
    # logf.writeNL("***** Begin ***********")
    # yamlFile = CreateFile(targetFile);
    cohorts=[]
    preCT = CohortTreatment(None)
    cohort_cnt=0
    preCohortId=''
    cohortIdx = -1
    first = True
    lessThan_90_days = True
    try:
        df =source_table
        # df = session.table(source_table)
        # pandas_df = df.to_pandas()
        for row in pandas_df.iterrows():
            ct=CohortTreatment(list(row))
            if ct.mrn == preCT.mrn:
                if lessThan_90_days is True:
                    diffDate = ct.serviceDate - preCT.serviceDate
                    if ct.cohortId == '' :
                        if diffDate.days < 90:
                            if first is True:
                                cohorts[cohortIdx].calcFirstTreatDate = ct.serviceDateStr
                                cohorts[cohortIdx].calcLastTreatDate = ct.serviceDateStr
                                cohorts[cohortIdx].calcFirstTreatTypeKey = ct.treatmenType
                                cohorts[cohortIdx].calcLastTreatTypeKey = ct.treatmenType
                                first = False
                            else:
                                cohorts[cohortIdx].calcLastTreatDate = ct.serviceDateStr
                                cohorts[cohortIdx].calcLastTreatTypeKey = ct.treatmenType
                            cohorts[cohortIdx].assigned = FORWARD
                            ct.assigned = FORWARD
                            ct.cohortId = preCohortId
                        else:
                            lessThan_90_days = False
                    else:
                        preCohortId=''
            else:
                preCohortId=''
            cohorts.append(ct)
            #print(ct)
            if ct.mrn != preCT.mrn:
                preCohortId = ''
                first = False
                cohortIdx = -1
                lessThan_90_days = False

            if ct.treatmenType=='1':
                preCohortId=ct.cohortId
                first = True
                cohortIdx = line_count
                lessThan_90_days = True
            preCT = ct
            line_count += 1
        # logf.writeNL('Cohorts processed forward')
        backward_process_cohorts(cohorts)
        # logf.writeNL('Processed backwards.')
        process_overlap(cohorts)
        # logf.writeNL('Processed overlays.')
        df = create_file_from_list(cohorts, targetFile)
        # logf.writeNL('Printed to file.')


    except Exception as e:
        # logf.writeNL("ERROR: " + str(e))
        raise e
    finally:
        return df
        # yamlFile.close()
        # logf.writeNL("***** processed cohorts file processed ***********")
        # logf.close()
    #print(f'Processed {line_count} lines.')

# # Main script

def model(dbt, session):
    dbt.config(
        materialized="table",
        alias='STG_CLARITY_CANCER_COHORT_TREATMENT_PROCESSED'
    )
    # Perform transformations using Python
    sourcetable = dbt.source("helix_analytics_de_proj_stg", "STG_CLARITY_CANCER_COHORT_TREATMENT_FILE_CSV")
    targetYamlFileName = r""
    df = process_cancer_center(sourcetable, targetYamlFileName, session)
    return df 


