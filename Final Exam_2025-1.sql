/* 

Database Querying in Health Final Project 

Server Name: esmpmdbpr4
 DB Name: CAMP_DM_Projection

 Complex Query Checklist - Inspect each step
	.	Visualize the question. Use the ERD 
	.	Identify the minimal fields and tables needed for query
	.	Identify filters
	.	Determine joining key
			Do counts on both tables before join and after join
	.	Determine what is the level of aggregation for the question. 
			Is this per patient, per patient-encounter, or patient-encounter-measurement?
	.	Add calculations, groupers on fields

Inspect each step

Inspect the data using Select top 10 of * from the join of these tables
	Inspect counts at each step
Try to make it easy to read
	Use comments
	Break out your logic so that the query is not overly complicated.
	
Use indentations
	Use capitalization
	Use aliases

Grading policy
	The code should run without an error.
	The grader should be able to reasonably follow your logic. 
	We will take different answers (outcomes) with sound logic.
*/
 
/* 
1. How many patients have Type I or Type II diabetes?
 Hint: Use ICD10 Code
*/
 

/* 
2. How many patients have an A1C > 6.4 and have Type II ICD10? */

/* 

3. How many patients with Type 1 diabetes are taking insulin? 
Hint: Use ICD10 Code and Pharmacutical Class
*/


/* 
4. How many patients with Type 2 Diabetes are taking metformin? 
Hint: Use ICD10 Code and Medication names of

*/


/* 
5. How many patients with high blood pressure (one reading over 140 systolic or 90 diastolic) have a hypertension dx (I10)? 
Hint: Use symptoms table and diagnosis Code, watch Clinical Correlation 2 video for more insights
*/


/* 
6. List top 5 medications by number of patients for patients with hypertension. Sort results with highest to lowest patient counts.
Hint: Use symptoms and meds tables; watch Clinical Correlation 2 video for more insights
*/


/*
7.	How many patients are compliant/non-compliant with their Glycemic Targets? 
Hint: A1C <= 6.4 is Compliant and A1C > 6.4 Non-Compliant; Patients should have A1C measured at least twice.
*/


/* 
8. How many patients went from normal to diabetic via A1C at any point in their records?
Hint: Patients should have A1C measured at least twice. The A1C < 5.7 is considered normal and compare the result dates.
*/


/*
9. How many patients are at risk for Type II diabetes without being diagnosed (not having any diabetes dx)?
Hint: At Risk for Type II Diabetes should be considered as 1) having pre-diabetes diagnosis or 2) BMI > 30 (Obesity Classification)
Hint: BMI can be calculated by using the weight and height. Consider units and outliers per patient (measurement error)
*/


/*
10. Fill in the following:
So ___ Workers ___ Home ___ time
*/