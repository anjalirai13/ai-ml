import time

class HillClimbing:
    def __init__(self, tpcost, hcost):
        self.tpcost = tpcost
        self.hcost = hcost
        self.path_taken = []
        self.s_iter = 0
        self.t_complexity = 0

    def hill_climbing_search(self, current_node, dest, path):
        """
        Implementation to find optimum path based on hill climbing algo. On successfully completing the search,
        path_taken is set to the optimum path

        :param current_node: current position of path search
        :param dest: goal state - the end of search
        :param path: path traversed until now
        :return:
        """
        if current_node == dest:
            self.path_taken = path[:]
            return True

        neighbor_nodes = list(self.tpcost[current_node].keys())

        if (neighbor_nodes == []):
            return False

        # cost based on travel cost + time + heuristic cost. Uncomment this line if this logic is relevant for computing the cost
        # neighbor_costs = [self.tpcost[current_node][node]["cost"] + self.tpcost[current_node][node]["time"] + self.hcost[node] for node in neighbor_nodes]

        # cost based only on heuristic cost as hill climbing is based on heuristics
        neighbor_costs = [self.hcost[node] for node in neighbor_nodes]

        min_neighbor_cost = min(neighbor_costs)
        min_neighbor_index = neighbor_costs.index(min_neighbor_cost)

        next_node = neighbor_nodes[min_neighbor_index]

        path.append(next_node)
        self.s_iter += 1

        return self.hill_climbing_search(next_node, dest, path)


    def find_optimal_path(self, src, dest):
        total_cost = 0
        total_time = 0
        s_time = time.perf_counter()
        goal_found = self.hill_climbing_search(src, dest, [src])

        e_time = time.perf_counter()
        self.t_complexity = round(e_time - s_time, 6)

        if (goal_found):
            initial_node = self.path_taken[0]
            for node in self.path_taken[1:]:
                total_cost += tpcost[initial_node][node]["cost"]
                total_time += tpcost[initial_node][node]["time"]
                initial_node = node
        else:
            print("No path from source to goal node")

        return total_cost, total_time


tpcost = {"A": {"B": {"cost": 500, "time": 3}, "C": {"cost": 650, "time": 2}, "D": {"cost": 850, "time": 3}},
          "B": {"C": {"cost": 1000, "time": 4}, "D": {"cost": 590, "time": 1.5}, "G": {"cost": 1250, "time": 3}},
          "C": {"D": {"cost": 600, "time": 3}},
          "D": {"E": {"cost": 700, "time": 2}, "G": {"cost": 1500, "time": 2}},
          "E": {"G": {"cost": 2500, "time": 3}},
          "G": {}}

hcost = {"A": 5, "B": 3, "C": 5, "D": 1.5, "E": 1.5, "G": 0}

hill_climbing = HillClimbing(tpcost, hcost)
op_cost, op_time = hill_climbing.find_optimal_path("A", "G")

if (len(hill_climbing.path_taken) > 0):
    # optimal path is successfully obtained
    print("Optimal Path:", hill_climbing.path_taken)
    print("Total Cost Taken: ", op_cost)
    print("Total Time taken: ", op_time, " hr")

print("Space Complexity:", hill_climbing.s_iter)
print("Time Complexity:", hill_climbing.t_complexity)
