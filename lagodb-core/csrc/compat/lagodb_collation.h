#ifndef LAGODB_COLLATION_H
#define LAGODB_COLLATION_H

#include "lagodb_pg_compat.h"

extern bool lagodb_collation_is_c(Oid collation);
extern bool lagodb_collation_ctype_is_c(Oid collation);

#endif
