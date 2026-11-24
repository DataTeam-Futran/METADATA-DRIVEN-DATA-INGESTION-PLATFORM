class IncrementalLoadError(Exception):
    """Base error for incremental load failures."""


class ConnectionValidationError(IncrementalLoadError):
    pass


class SchemaValidationError(IncrementalLoadError):
    pass


class DependencyValidationError(IncrementalLoadError):
    pass


class MappingError(IncrementalLoadError):
    pass
