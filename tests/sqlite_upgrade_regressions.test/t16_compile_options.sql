-- The compile options reported are 3.51's, not 3.28's: ENABLE_JSON1 no longer exists, and OMIT_DESERIALIZE is set.
select sqlite_compileoption_used('ENABLE_JSON1') as json1, sqlite_compileoption_used('OMIT_DESERIALIZE') as omit_deserialize;
