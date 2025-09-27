% Rules
classify(Direction, A0, A1, A2, A3, A4, A5, A6, A7, A8, A9, A10, A11, A12, A13) :-
    (A3 = true, A0 = true, A10 = true, A5 = true, A6 = true) -> Direction = c3;
    (A3 = true, A0 = true, A10 = true, A5 = true, A6 = false) -> Direction = c0;
    (A3 = true, A0 = true, A10 = true, A5 = false) -> Direction = c1;
    (A3 = true, A0 = true, A10 = false, A8 = true) -> Direction = c0;
    (A3 = true, A0 = true, A10 = false, A8 = false, A4 = true) -> Direction = c3;
    (A3 = true, A0 = true, A10 = false, A8 = false, A4 = false) -> Direction = c2;
    (A3 = true, A0 = false, A8 = true, A10 = true) -> Direction = c1;
    (A3 = true, A0 = false, A8 = true, A10 = false) -> Direction = c0;
    (A3 = true, A0 = false, A8 = false) -> Direction = c1;
    (A3 = false, A10 = true, A2 = true) -> Direction = c0;
    (A3 = false, A10 = true, A2 = false, A13 = true, A0 = true) -> Direction = c3;
    (A3 = false, A10 = true, A2 = false, A13 = true, A0 = false) -> Direction = c0;
    (A3 = false, A10 = true, A2 = false, A13 = false) -> Direction = c3;
    (A3 = false, A10 = false) -> Direction = c0.

% Predicate
pragyan_rover :-
    nl,
    write('Enter the value of A0 (true or false)'),
    read(A0),
    write('Enter the value of A1 (true or false)'),
    read(A1),
    write('Enter the value of A2 (true or false)'),
    read(A2),
    write('Enter the value of A3 (true or false)'),
    read(A3),
    write('Enter the value of A4 (true or false)'),
    read(A4),
    write('Enter the value of A5 (true or false)'),
    read(A5),
    write('Enter the value of A6 (true or false)'),
    read(A6),
    write('Enter the value of A7 (true or false)'),
    read(A7),
    write('Enter the value of A8 (true or false)'),
    read(A8),
    write('Enter the value of A9 (true or false)'),
    read(A9),
    write('Enter the value of A10 (true or false)'),
    read(A10),
    write('Enter the value of A11 (true or false)'),
    read(A11),
    write('Enter the value of A12 (true or false)'),
    read(A12),
    write('Enter the value of A13 (true or false)'),
    read(A13),
    classify(Direction, A0, A1, A2, A3, A4, A5, A6, A7, A8, A9, A10, A11, A12, A13),
    (
        Direction = c0 ->
            write('Rover should move forward');
        Direction = c1 ->
            write('Rover should move left');
        Direction = c2 ->
            write('Rover should move right');
        Direction = c3 ->
            write('Rover should move backward');
        write('Invalid combination')
    ).


main :-
write("Starting the program"),
nl,
pragyan_rover.