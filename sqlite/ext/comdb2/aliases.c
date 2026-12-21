/*
   Copyright 2026 Bloomberg Finance L.P.

   Licensed under the Apache License, Version 2.0 (the "License");
   you may not use this file except in compliance with the License.
   You may obtain a copy of the License at

       http://www.apache.org/licenses/LICENSE-2.0

   Unless required by applicable law or agreed to in writing, software
   distributed under the License is distributed on an "AS IS" BASIS,
   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
   See the License for the specific language governing permissions and
   limitations under the License.
 */
#if (!defined(SQLITE_CORE) || defined(SQLITE_BUILDING_FOR_COMDB2)) \
    && !defined(SQLITE_OMIT_VIRTUALTABLE)

#if defined(SQLITE_BUILDING_FOR_COMDB2) && !defined(SQLITE_CORE)
# define SQLITE_CORE 1
#endif

#include <stddef.h>
#include <comdb2systblInt.h>
#include <ezsystables.h>
#include "alias.h"

sqlite3_module systblAliasesModule = {
    .access_flag = CDB2_ALLOW_USER,
};

static int get_aliases(void **data, int *npoints)
{
    alias_entry_t *entries;

    if (get_all_aliases(&entries, npoints))
        return SQLITE_NOMEM;
    *data = entries;
    return SQLITE_OK;
}

static void release_aliases(void *data, int npoints)
{
    free_all_aliases(data, npoints);
}

int systblAliasesInit(sqlite3 *db)
{
    return create_system_table(
        db, "comdb2_aliases", &systblAliasesModule,
        get_aliases, release_aliases, sizeof(alias_entry_t),
        CDB2_CSTRING, "name", -1, offsetof(alias_entry_t, alias),
        CDB2_CSTRING, "target", -1, offsetof(alias_entry_t, target),
        SYSTABLE_END_OF_FIELDS);
}
#endif /* (!defined(SQLITE_CORE) || defined(SQLITE_BUILDING_FOR_COMDB2)) \
          && !defined(SQLITE_OMIT_VIRTUALTABLE) */
