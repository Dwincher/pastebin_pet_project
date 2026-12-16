from sqlalchemy.exc import IntegrityError


def unique_violation_constraint(exc: IntegrityError) -> str | None:
    # The asyncpg dialect wraps driver errors; constraint_name lives on the inner one.
    orig: BaseException | None = exc.orig
    while orig is not None:
        if getattr(orig, "sqlstate", None) == "23505":
            name = getattr(orig, "constraint_name", None)
            if name:
                return str(name)
        orig = getattr(orig, "orig", None)
    return None
