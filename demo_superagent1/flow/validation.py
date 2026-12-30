"""Collect independent diagnostics for one draft, using its original JSON pointers."""


class ValidationIssues(dict):
    """Earlier, more specific checks own their pointer; no implicit parent suppression."""

    def __setitem__(self, path, message):
        self.setdefault(path, message)

    def update(self, other=(), **kwargs):
        for path, message in dict(other, **kwargs).items():
            self.setdefault(path, message)

    merge = update

    def under(self, path):
        return path in self or any(key.startswith(path + '/') for key in self)
