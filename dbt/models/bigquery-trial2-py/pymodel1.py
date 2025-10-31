def model(dbt, session):
   dbt.config(submission_method="bigframes")
   bdf = dbt.ref("sqlmodel1") #loading from prev step
   return bdf