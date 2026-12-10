"""Bridge background-job persistence to the Java data-root service."""


class JobRepository:
    def __init__(self, database):
        self.database = database
        self.database._storage("job.initialize")

    def has_unfinished(self, identities, excluded_kinds):
        return self.database._storage("job.has_unfinished", ids=list(identities), excluded=list(excluded_kinds))

    def queued(self, authorized, active):
        return self.database._storage("job.queued", authorized=sorted(authorized), active=sorted(active))

    def create(self, identity, kind, args):
        self.database._storage("job.create", id=identity, kind=kind, args=args)

    def get(self, identity):
        return self.database._storage("job.get", id=identity)

    def recent(self):
        return self.database._storage("job.recent")

    def update(self, identity, values):
        return self.database._storage("job.update", id=identity, values=values)
