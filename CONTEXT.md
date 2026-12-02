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
One way of getting the workshop to participants. There are exactly two: the Vocareum delivery and the fork delivery.
_Avoid_: Mode, track, flavor

**Vocareum delivery**:
A delivery where Vocareum provisions the workspace and gives each participant their own catalog; the lab files arrive in the content ZIP.

**Fork delivery**:
A delivery where the participant forks the repository and opens it as a Git folder in a workspace of their own or their organization's.
_Avoid_: GitHub delivery, self-paced delivery

**Lab files**:
The single set of files every participant gets, whatever the delivery: the lab notebooks, helpers, pipeline code and sample data. It is what the `main` branch holds.
_Avoid_: Participant tree, courseware

**Lab folder**:
The copy of the lab files in a participant's own workspace home folder, `databricks-workshop-patient-journey`.
_Avoid_: Lab home, repo folder

**Content ZIP**:
The lab files packaged for the Vocareum delivery.

**Courseware**:
What a facilitator uploads to Vocareum for one delivery: the content ZIP plus its course configuration.
_Avoid_: Assignment materials

## The lab

**Lab catalog**:
The Unity Catalog catalog a participant builds in: their own catalog on Vocareum, or one they choose (possibly shared) in a fork delivery.

**User prefix**:
The participant's email address made safe for object names, put in front of every lab object so participants never collide, even in a shared lab catalog.
_Avoid_: Lab name, city name

**Lab objects**:
Everything a participant creates during the lab: their schemas, landing volume, pipeline, job and data quality report. Cleaning up removes exactly these.

**Sample data**:
The synthetic (Synthea) patient and condition files shipped in the lab files.

**Landing volume**:
The participant's volume that the pipeline reads source files from.

**Change batch**:
A small set of updated patient records loaded after the first run to show the patient history (SCD Type 2).
