import time

class IDAStar:
    def __init__(self, tpcost, hcost):
        self.tpcost = tpcost
        self.hcost = hcost
        self.path_taken = []
        self.goal_found = False
        self.s_iter = 0

    def tree_traversal(self, cnode, dest, threshold, distance):
        min_path = float('inf')
        if distance > threshold:
            return distance
        if cnode == dest:
            self.goal_found = True
            self.path_taken.append(cnode)
            return min_path
        for nnode in self.tpcost[cnode]:
            self.s_iter += 1
            pathcost = float(self.tpcost[cnode][nnode]["cost"]) + float(self.tpcost[cnode][nnode]["time"]) + float(self.hcost[nnode])
            print(f'cnode: {cnode} nnode: {nnode} pathcost: {pathcost + distance}' )
            res2 = self.tree_traversal(nnode, dest, threshold, pathcost + distance)
            if res2 < min_path:
                min_path = res2
            if self.goal_found:
                self.path_taken.insert(0, cnode)
                break
        return min_path

    def ida_star_search(self, src, dest):
        i = 0
        max_iter = 1000
        s_complexity = 0
        threshold = self.hcost[src]
        s_time = time.perf_counter()
        while not self.goal_found:
            min_path = self.tree_traversal(src, dest, threshold, 0)
            if not self.goal_found:
                threshold = min_path
            else:
                print("Goal Found !!! Path taken : ", self.path_taken)
            i += 1
            if i > max_iter:
                break
            if self.s_iter > s_complexity:
                s_complexity = self.s_iter
            self.s_iter = 0
        e_time = time.perf_counter()

        return round(e_time - s_time, 6), s_complexity


tpcost = {"A": {"B": {"cost": 500, "time": 3}, "C": {"cost": 650, "time": 2}, "D": {"cost": 850, "time": 3}},
          "B": {"C": {"cost": 1000, "time": 4}, "D": {"cost": 590, "time": 1.5}, "G": {"cost": 1250, "time": 3}},
          "C": {"D": {"cost": 600, "time": 3}},
          "D": {"E": {"cost": 700, "time": 2}, "G": {"cost": 1500, "time": 2}},
          "E": {"G": {"cost": 2500, "time": 3}},
          "G": {}}

hcost = {"A": 5, "B": 3, "C": 5, "D": 1.5, "E": 1.5, "G": 0}

ida_star = IDAStar(tpcost, hcost)
t_complexity, s_complexity = ida_star.ida_star_search("A", "G")

print("Time Complexity: ", t_complexity, " seconds")
print("Space Complexity : ", s_complexity)
