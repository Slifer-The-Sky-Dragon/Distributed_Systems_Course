class ServerLogger:
    def __init__(self):
        self.logs = ""
        self.line = 1
        self.new_view_logs = ""
        self.new_view_line = 1

    def add_log(self, new_log, is_new_view=False):
        self.logs += f"[{self.line}] - {new_log} \n ----------------- \n"
        self.line += 1
        if is_new_view:
            self.new_view_logs += f"[{self.new_view_line}] - {new_log} \n ----------------- \n"
            self.new_view_line += 1

    def get_logs(self):
        return self.logs

    def get_view_logs(self):
        return self.new_view_logs