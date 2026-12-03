# Patient journey workshop

A hands-on workshop where each participant builds a Lakeflow Spark Declarative Pipeline over synthetic patient data, from raw files to a data quality report, inside a Databricks workspace.

## People

**Participant**:
A person taking the workshop, working as an ordinary (non-admin) workspace user.
_Avoid_: Student, attendee, lab user

**Facilitator**:
A person who runs a delivery: sets it up, leads the session and supports participants.
_Avoid_: Instructor, teacher, admin

**Maintainer**:
A person who changes the workshop itself and releases it.
_Avoid_: Developer, author

## Delivering the workshop

**Delivery**:
One way of getting the workshop to participants. There are exactly two: the Vocareum delivery and the own-workspace delivery.
_Avoid_: Mode, track, flavor

**Vocareum delivery**:
A delivery where Vocareum provisions the workspace and gives each participant their own catalog; the lab files arrive in the content ZIP.

**Own-workspace delivery**:
A delivery in a workspace of the participant's own or their organization's. The participant gets the lab files either by forking the repository and opening the fork as a Git folder, or by importing the repository as a ZIP.
_Avoid_: Fork delivery, GitHub delivery, self-paced delivery

**Lab files**:
The single set of files every participant gets, whatever the delivery: the lab notebooks, helpers, pipeline code and data. It is what the `main` branch holds.
_Avoid_: Participant tree, courseware

**Lab folder**:
The copy of the lab files in a participant's own workspace home folder, usually `databricks-workshop-patient-journey`. Its name can differ, for example after a ZIP import, and the lab doesn't depend on it.
_Avoid_: Lab home, repo folder

**Content ZIP**:
The lab files packaged for the Vocareum delivery.

**Courseware**:
What a facilitator uploads to Vocareum for one delivery: the content ZIP plus its course configuration.
_Avoid_: Assignment materials

## The lab

**Lab catalog**:
The Unity Catalog catalog a participant builds in: their own catalog on Vocareum, or one they choose (possibly shared) in an own-workspace delivery.

**User prefix**:
The participant's email address made safe for object names, put in front of every lab object so participants never collide, even in a shared lab catalog.
_Avoid_: Lab name, city name

**Lab objects**:
Everything a participant creates during the lab: their schemas, landing volume, pipeline, job and data quality report. Cleaning up removes exactly these.

**Data**:
The synthetic (Synthea) patient and condition files shipped in the lab files. Each participant lands them in their landing volume before the pipeline's first run.
_Avoid_: Sample data

**Landing volume**:
The participant's volume that the pipeline reads source files from.

**Change batch**:
A small set of updated patient records loaded after the first run to show the patient history (SCD Type 2).

## Exercises

**Exercise**:
A marked gap in the lab files that the participant fills in with their own code, in the pipeline code or in the pipeline and job definitions.
_Avoid_: Task, assignment, challenge

**Skeleton**:
The lab files as participants receive them, with every exercise left as a hint to fill in.
_Avoid_: Starter code, template

**Hint**:
The comment that stands in for an exercise in the skeleton, telling the participant what to write.

**Stub**:
The code under a hint in the skeleton. It keeps the unfinished lab files running, and the participant replaces it.
_Avoid_: Placeholder, scaffold

**Solution**:
The completed code for the exercises. Only maintainers and facilitators have it; it never ships in the lab files.
_Avoid_: Answer key, reference implementation

**Layer check**:
`lab.check()`: compares each layer's row counts with those of the completed pipeline on the data, then checks the exercises a count can't see (silver's expectations in the latest update, and the patient history's start times against the patient files' arrival times). It names each layer's first problem, with a hint. Participants and facilitators use it to tell that a layer is done before a checkpoint.
_Avoid_: Validation, test

**Checkpoint**:
A moment in a live delivery where the facilitator shows the solution for one part, so participants who fell behind can catch up and everyone continues together.
_Avoid_: Sync point, milestone
